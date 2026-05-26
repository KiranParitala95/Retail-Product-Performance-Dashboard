# pipeline/ingest.py
#
# Ingests retail data from 3 source systems:
#   1. Transactional DB (orders)
#   2. Product catalog REST API
#   3. Inventory CSV from S3
# All raw data lands in Databricks Delta tables (Bronze layer).

import logging
import os
from datetime import datetime, timezone, date

import boto3
import pandas as pd
import psycopg2
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config.settings import (
    DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD,
    PRODUCT_API_BASE_URL, PRODUCT_API_KEY,
    INVENTORY_S3_PATH,
    DATABRICKS_HOST, DATABRICKS_TOKEN,
    LOG_LEVEL,
)

logger = logging.getLogger(__name__)
logger.setLevel(LOG_LEVEL)

# batch date for partitioning — defaults to today, overrideable for backfills
BATCH_DATE = os.getenv("BATCH_DATE", date.today().isoformat())


# ── DB Ingestion ─────────────────────────────────────────────────

def get_db_connection():
    """Open a connection to the transactional orders database."""
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        connect_timeout=10,
    )


def ingest_orders(batch_date: str) -> pd.DataFrame:
    """Pull orders for a given batch date from the transactional DB."""
    logger.info(f"Ingesting orders for batch date: {batch_date}")
    query = """
        SELECT
            order_id,
            customer_id,
            product_id,
            quantity,
            unit_price,
            order_date,
            status,
            created_at
        FROM orders
        WHERE DATE(order_date) = %(batch_date)s
          AND status NOT IN ('cancelled', 'test')
    """
    try:
        conn = get_db_connection()
        df   = pd.read_sql(query, conn, params={"batch_date": batch_date})
        conn.close()
        logger.info(f"Orders ingested: {len(df)} records")
        return df
    except Exception as e:
        logger.error(f"Failed to ingest orders: {e}")
        raise


# ── Product API Ingestion ─────────────────────────────────────────

def build_http_session() -> requests.Session:
    """Build requests session with retry logic."""
    session = requests.Session()
    retry   = Retry(total=3, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"Authorization": f"Bearer {PRODUCT_API_KEY}"})
    return session


def ingest_products() -> pd.DataFrame:
    """Fetch full product catalog from REST API with pagination."""
    logger.info("Ingesting product catalog from API...")
    session  = build_http_session()
    products = []
    page     = 1

    while True:
        try:
            resp = session.get(
                f"{PRODUCT_API_BASE_URL}/products",
                params={"page": page, "page_size": 200},
                timeout=30,
            )
            resp.raise_for_status()
            data = resp.json()

            # API may return dict with 'items' key or a direct list
            items = data.get("items", data) if isinstance(data, dict) else data
            if not items:
                break

            products.extend(items)
            logger.info(f"Page {page}: {len(items)} products fetched")

            # stop if we've hit the last page
            if isinstance(data, dict) and not data.get("has_next", False):
                break
            page += 1

        except requests.exceptions.RequestException as e:
            logger.error(f"Product API error on page {page}: {e}")
            break

    df = pd.DataFrame(products)
    logger.info(f"Total products ingested: {len(df)}")
    return df


# ── Inventory CSV Ingestion ───────────────────────────────────────

def ingest_inventory() -> pd.DataFrame:
    """
    Download latest inventory CSV from S3 and load into a DataFrame.
    Finance team drops this file every day — naming isn't always consistent
    so we just grab the most recently modified one. Not ideal, but it works.
    """
    logger.info("Ingesting inventory CSV from S3...")
    s3     = boto3.client("s3")
    bucket = INVENTORY_S3_PATH.replace("s3a://", "").split("/")[0]
    prefix = "/".join(INVENTORY_S3_PATH.replace("s3a://", "").split("/")[1:])

    try:
        objects = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
        if "Contents" not in objects:
            logger.warning("No inventory files found in S3 — skipping.")
            return pd.DataFrame()

        # get most recently modified file
        latest = sorted(objects["Contents"], key=lambda x: x["LastModified"], reverse=True)[0]
        key    = latest["Key"]
        logger.info(f"Reading inventory file: {key}")

        obj = s3.get_object(Bucket=bucket, Key=key)
        df  = pd.read_csv(obj["Body"])
        logger.info(f"Inventory records ingested: {len(df)}")
        return df

    except Exception as e:
        logger.error(f"Failed to ingest inventory CSV: {e}")
        raise


# ── Main ──────────────────────────────────────────────────────────

def run_ingestion():
    """Ingest from all 3 source systems and log results."""
    logger.info(f"Starting retail ingestion pipeline for batch: {BATCH_DATE}")

    df_orders    = ingest_orders(BATCH_DATE)
    df_products  = ingest_products()
    df_inventory = ingest_inventory()

    # TODO: write to Databricks Delta tables (Bronze layer)
    # In a real deployment these DataFrames would be written via
    # spark.createDataFrame(df).write.format("delta").save(...)
    # Keeping this separate so ingestion can be tested without a Spark session

    logger.info(
        f"Ingestion complete — "
        f"Orders: {len(df_orders)} | "
        f"Products: {len(df_products)} | "
        f"Inventory: {len(df_inventory)}"
    )
    return df_orders, df_products, df_inventory


if __name__ == "__main__":
    run_ingestion()
