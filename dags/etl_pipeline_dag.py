"""
ETL Pipeline DAG
================
Orchestrates the end-to-end data pipeline:
  1. ingest_raw_data  → runs ingest_to_snowflake.py
  2. dbt_run          → runs dbt run (all models)

Schedule: daily at midnight UTC
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

DBT_DIR = "/opt/airflow/onlinepajak_dbt"

with DAG(
    dag_id="etl_pipeline",
    description="Ingest raw data to Snowflake then run dbt transformations",
    default_args=DEFAULT_ARGS,
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["onlinepajak", "snowflake", "dbt"],
) as dag:

    ingest_raw_data = BashOperator(
        task_id="ingest_raw_data",
        bash_command="cd /opt/airflow && python3 ingest_to_snowflake.py",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_DIR} && dbt build --profiles-dir .",
    )

    ingest_raw_data >> dbt_run
