# pipeline/transform.py
#
# Spark transformations for the Retail Product Performance pipeline.
# Reads Bronze Delta tables from Databricks, applies cleaning + joins,
# and writes Silver and Gold tables to Snowflake and BigQuery.

import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType, DateType
)

from config.settings import (
    SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD,
    SNOWFLAKE_DATABASE, SNOWFLAKE_SCHEMA, SNOWFLAKE_WAREHOUSE,
    SF_TABLE_ORDERS, SF_TABLE_PRODUCTS, SF_TABLE_REVENUE,
    GCP_PROJECT_ID, BQ_DATASET, BQ_TABLE_REVENUE,
    SPARK_PACKAGES, THRESHOLDS, LOG_LEVEL,
)
from pipeline.quality_checks import run_quality_checks

logger = logging.getLogger(__name__)
logger.setLevel(LOG_LEVEL)

# Snowflake connection options — reused across all SF writes
SF_OPTIONS = {
    "sfURL":       f"{SNOWFLAKE_ACCOUNT}.snowflakecomputing.com",
    "sfUser":      SNOWFLAKE_USER,
    "sfPassword":  SNOWFLAKE_PASSWORD,
    "sfDatabase":  SNOWFLAKE_DATABASE,
    "sfSchema":    SNOWFLAKE_SCHEMA,
    "sfWarehouse": SNOWFLAKE_WAREHOUSE,
}

# Explicit schema for orders Bronze table — don't let Spark infer this
ORDERS_SCHEMA = StructType([
    StructField("order_id",    StringType(),    False),
    StructField("customer_id", StringType(),    True),
    StructField("product_id",  StringType(),    False),
    StructField("quantity",    IntegerType(),   True),
    StructField("unit_price",  DoubleType(),    True),
    StructField("order_date",  DateType(),      True),
    StructField("status",      StringType(),    True),
    StructField("created_at",  TimestampType(), True),
    StructField("_batch_date", StringType(),    True),
])

PRODUCTS_SCHEMA = StructType([
    StructField("product_id",   StringType(), False),
    StructField("product_name", StringType(), True),
    StructField("category",     StringType(), True),
    StructField("cost_price",   DoubleType(), True),
    StructField("brand",        StringType(), True),
])


def build_spark_session() -> SparkSession:
    """Initialize Spark session with Snowflake + BigQuery + S3 connectors."""
    return (
        SparkSession.builder
        .appName("Retail_Product_Performance_Transform")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.DefaultAWSCredentialsProviderChain")
        .getOrCreate()
    )


def read_bronze_orders(spark: SparkSession) -> DataFrame:
    """Read orders Bronze Delta table with explicit schema."""
    logger.info("Reading Bronze orders table...")
    df = (
        spark.read
        .schema(ORDERS_SCHEMA)
        .format("delta")
        .load("dbfs:/mnt/bronze/orders")
    )
    logger.info(f"Bronze orders loaded: {df.count()} records")
    return df


def read_bronze_products(spark: SparkSession) -> DataFrame:
    """Read products Bronze Delta table with explicit schema."""
    logger.info("Reading Bronze products table...")
    df = (
        spark.read
        .schema(PRODUCTS_SCHEMA)
        .format("delta")
        .load("dbfs:/mnt/bronze/products")
    )
    logger.info(f"Bronze products loaded: {df.count()} records")
    return df


def apply_silver_transformations(df_orders: DataFrame, df_products: DataFrame) -> DataFrame:
    """
    Join orders with product catalog, compute derived metrics,
    and clean up the data for the Silver layer.
    """
    logger.info("Applying Silver transformations...")

    # clean orders first
    df_orders_clean = (
        df_orders
        .dropDuplicates(["order_id"])
        .dropna(subset=["order_id", "product_id", "quantity", "unit_price"])
        .filter(F.col("quantity") > 0)
        .filter(F.col("unit_price") > 0)
        .withColumn("total_revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
    )

    # join with product catalog to enrich order data
    df_silver = (
        df_orders_clean
        .join(df_products, on="product_id", how="left")
        .withColumn("margin_pct",
            F.when(F.col("cost_price").isNotNull(),
                F.round(((F.col("unit_price") - F.col("cost_price")) / F.col("unit_price")) * 100, 2)
            ).otherwise(F.lit(None))
        )
        .withColumn("order_month",   F.date_trunc("month", F.col("order_date")))
        .withColumn("pipeline_version", F.lit("1.0.0"))
        .withColumn("processed_at",  F.lit(datetime.now(timezone.utc).isoformat()))
    )

    logger.info(f"Silver records after transformation: {df_silver.count()}")
    return df_silver


def build_revenue_kpis(df_silver: DataFrame) -> DataFrame:
    """
    Aggregate Silver data into revenue KPIs by product and category.
    This is what Powers the Power BI dashboard.
    """
    logger.info("Building revenue KPI aggregations...")

    df_kpis = (
        df_silver
        .groupBy("product_id", "product_name", "category", "brand", "order_month")
        .agg(
            F.round(F.sum("total_revenue"), 2).alias("total_revenue"),
            F.sum("quantity").alias("total_units_sold"),
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.avg("unit_price"), 2).alias("avg_unit_price"),
            F.round(F.avg("margin_pct"), 2).alias("avg_margin_pct"),
        )
        .withColumn("revenue_rank",
            F.rank().over(
                __import__("pyspark.sql.window", fromlist=["Window"])
                .Window.partitionBy("order_month")
                .orderBy(F.desc("total_revenue"))
            )
        )
    )

    logger.info(f"KPI records built: {df_kpis.count()}")
    return df_kpis


def write_to_snowflake(df: DataFrame, table: str, mode: str = "append") -> None:
    """Write DataFrame to Snowflake using the Spark-Snowflake connector."""
    logger.info(f"Writing to Snowflake: {SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{table}")
    (
        df.write
        .format("net.snowflake.spark.snowflake")
        .options(**SF_OPTIONS)
        .option("dbtable", table)
        .mode(mode)
        .save()
    )
    logger.info(f"Snowflake write complete: {table}")


def write_to_bigquery(df: DataFrame, table: str, mode: str = "append") -> None:
    """Write DataFrame to GCP BigQuery."""
    bq_table = f"{GCP_PROJECT_ID}.{BQ_DATASET}.{table}"
    logger.info(f"Writing to BigQuery: {bq_table}")
    (
        df.write
        .format("bigquery")
        .option("table", bq_table)
        .mode(mode)
        .save()
    )
    logger.info(f"BigQuery write complete: {bq_table}")


def run_transformation():
    """Orchestrate full Bronze → Silver → Gold transformation."""
    spark = build_spark_session()

    try:
        # Read Bronze
        df_orders   = read_bronze_orders(spark)
        df_products = read_bronze_products(spark)

        # Bronze → Silver
        df_silver = apply_silver_transformations(df_orders, df_products)

        # Cache Silver — reused for quality checks, KPIs, and both warehouse writes
        df_silver = df_silver.cache()
        df_silver.count()
        logger.info("df_silver cached.")

        # Quality checks before writing anywhere
        run_quality_checks(df_silver)

        # Write Silver to Snowflake
        write_to_snowflake(df_silver, SF_TABLE_ORDERS)

        # Silver → Gold (KPI aggregations)
        df_kpis = build_revenue_kpis(df_silver)

        # Write Gold to both Snowflake and BigQuery
        write_to_snowflake(df_kpis, SF_TABLE_REVENUE)
        write_to_bigquery(df_kpis, BQ_TABLE_REVENUE)

        logger.info("Transformation pipeline completed successfully.")

    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        raise
    finally:
        df_silver.unpersist()
        spark.stop()


if __name__ == "__main__":
    run_transformation()
