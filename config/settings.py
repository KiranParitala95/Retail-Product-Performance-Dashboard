# config/settings.py
#
# All configuration loaded strictly from environment variables.
# Never hardcode credentials — use a .env file locally and
# secrets manager (AWS Secrets Manager / GCP Secret Manager) in production.
#
# Local setup:
#   1. Copy .env.example to .env
#   2. Fill in your actual values
#   3. Run: export $(cat .env | xargs) before running the pipeline

import os


def _require(key: str) -> str:
    """Fetch a required environment variable — fail fast if missing.
    
    This is intentional. A missing credential should crash immediately
    with a clear error — not silently use a placeholder and fail later
    in a confusing way deep inside the pipeline.
    """
    value = os.environ.get(key)
    if not value:
        raise EnvironmentError(
            f"Required environment variable '{key}' is not set. "
            f"Check your .env file or environment configuration."
        )
    return value


# ── Databricks Configuration ────────────────────────────────────
DATABRICKS_HOST    = _require("DATABRICKS_HOST")
DATABRICKS_TOKEN   = _require("DATABRICKS_TOKEN")
DATABRICKS_CLUSTER = _require("DATABRICKS_CLUSTER_ID")

# ── Snowflake Configuration ─────────────────────────────────────
SNOWFLAKE_ACCOUNT   = _require("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_USER      = _require("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD  = _require("SNOWFLAKE_PASSWORD")
SNOWFLAKE_DATABASE  = os.getenv("SNOWFLAKE_DATABASE",  "RETAIL_DB")
SNOWFLAKE_SCHEMA    = os.getenv("SNOWFLAKE_SCHEMA",    "PUBLIC")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SNOWFLAKE_ROLE      = os.getenv("SNOWFLAKE_ROLE",      "SYSADMIN")

# Snowflake table targets
SF_TABLE_ORDERS  = "ORDERS_CLEAN"
SF_TABLE_PRODUCTS = "PRODUCTS_CLEAN"
SF_TABLE_REVENUE = "REVENUE_KPIS"
SF_TABLE_ALERTS  = "DATA_ALERTS"

# ── GCP / BigQuery Configuration ───────────────────────────────
GCP_PROJECT_ID  = _require("GCP_PROJECT_ID")
GCP_CREDENTIALS = _require("GOOGLE_APPLICATION_CREDENTIALS")
BQ_DATASET      = os.getenv("BQ_DATASET", "retail_analytics")
BQ_TABLE_REVENUE = "revenue_kpis"

# ── Source System Configuration ─────────────────────────────────
DB_HOST     = _require("DB_HOST")
DB_PORT     = os.getenv("DB_PORT", "5432")
DB_NAME     = _require("DB_NAME")
DB_USER     = _require("DB_USER")
DB_PASSWORD = _require("DB_PASSWORD")

# Product catalog API
PRODUCT_API_BASE_URL = _require("PRODUCT_API_BASE_URL")
PRODUCT_API_KEY      = _require("PRODUCT_API_KEY")

# Inventory CSV drop location (S3)
INVENTORY_S3_PATH = _require("INVENTORY_S3_PATH")

# ── Alerting ────────────────────────────────────────────────────
ALERT_EMAIL = os.getenv("ALERT_EMAIL", "kiranparitala95@gmail.com")

# ── Spark Packages ──────────────────────────────────────────────
SPARK_PACKAGES = ",".join([
    "net.snowflake:spark-snowflake_2.12:2.12.0-spark_3.4",
    "net.snowflake:snowflake-jdbc:3.13.30",
    "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.32.2",
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
])

# ── Data Quality Thresholds ─────────────────────────────────────
THRESHOLDS = {
    "unit_price":    {"min": 0.01,  "max": 99999.0},
    "quantity":      {"min": 1,     "max": 10000},
    "total_revenue": {"min": 0.01,  "max": 9999999.0},
    "margin_pct":    {"min": -50.0, "max": 100.0},
}

# ── Pipeline Config ─────────────────────────────────────────────
LOG_LEVEL    = os.getenv("LOG_LEVEL",    "INFO")
PIPELINE_ENV = os.getenv("PIPELINE_ENV", "dev")   # dev | staging | prod
BATCH_DATE   = os.getenv("BATCH_DATE",   "")       # override for backfills
