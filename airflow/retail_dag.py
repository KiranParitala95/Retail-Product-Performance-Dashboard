# airflow/retail_dag.py
#
# Airflow DAG for Retail Product Performance pipeline.
# Runs daily: Ingest → Spark Transform → dbt → Quality Checks → Alerts

import sys
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.email import EmailOperator
from airflow.utils.trigger_rule import TriggerRule

# Make pipeline/ and config/ importable regardless of Airflow host setup
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from pipeline.ingest import run_ingestion
from pipeline.transform import run_transformation
from config.settings import ALERT_EMAIL

# ── dbt project path ────────────────────────────────────────────
# Loaded from Airflow Variable — set this before triggering the DAG:
#   airflow variables set dbt_project_path /path/to/your/dbt/project
# Falls back to a default path if variable is not set — avoids DAG
# parse failures in development environments.
DBT_PROJECT_PATH = Variable.get(
    "dbt_project_path",
    default_var=os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "dbt")
)

default_args = {
    "owner":            "kiran.paritala",
    "depends_on_past":  False,
    "start_date":       datetime(2024, 1, 1),
    "retries":          2,
    "retry_delay":      timedelta(minutes=10),
    "email_on_failure": True,
    "email_on_retry":   False,
    "email":            [ALERT_EMAIL],
}

with DAG(
    dag_id="retail_performance_pipeline",
    default_args=default_args,
    description="Daily retail ETL — source systems → Snowflake + BigQuery → Power BI",
    schedule="0 6 * * *",   # runs at 6 AM daily — dashboard ready by morning standup
    catchup=False,
    max_active_runs=1,
    tags=["retail", "data-engineering", "snowflake", "bigquery", "dbt"],
) as dag:

    # Task 1 — ingest from all 3 source systems
    ingest_task = PythonOperator(
        task_id="ingest_source_data",
        python_callable=run_ingestion,
        doc_md="""
        Pulls orders from transactional DB, product catalog from REST API,
        and inventory CSV from S3. Lands all data in Databricks Bronze tables.
        """,
    )

    # Task 2 — Spark transformations Bronze → Silver
    transform_task = PythonOperator(
        task_id="spark_transform",
        python_callable=run_transformation,
        doc_md="""
        Reads Bronze Delta tables, joins orders with product catalog,
        runs quality checks, and writes Silver data to Snowflake.
        """,
    )

    # Task 3 — dbt models Silver → Gold
    # dbt_project_path loaded from Airflow Variable — no hardcoding
    dbt_task = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {DBT_PROJECT_PATH} && "
            "dbt build --select staging.stg_orders marts.revenue_kpis "
            "--target prod "
            "--vars '{\"batch_date\": \"{{ ds }}\"}'"
        ),
        doc_md="""
        Runs dbt staging and mart models against Snowflake.
        Automatically runs dbt tests after each model build.
        {{ ds }} passes the Airflow execution date as batch_date.
        Set Airflow Variable 'dbt_project_path' before triggering:
            airflow variables set dbt_project_path /path/to/dbt/project
        """,
    )

    # Task 4 — failure alert fans in from ALL upstream tasks
    failure_alert = EmailOperator(
        task_id="send_failure_alert",
        to=ALERT_EMAIL,
        subject="[ALERT] Retail Performance Pipeline Failed — {{ ds }}",
        html_content="""
        <h3>Pipeline Failure Detected</h3>
        <p>The Retail Performance DAG failed for batch date: <strong>{{ ds }}</strong></p>
        <p>Dashboard data may be stale. Check Airflow logs for details.</p>
        """,
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    # ── Dependencies ─────────────────────────────────────────────
    ingest_task >> transform_task >> dbt_task
    [ingest_task, transform_task, dbt_task] >> failure_alert
