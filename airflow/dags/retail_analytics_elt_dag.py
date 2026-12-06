from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Absolute paths on your Ubuntu machine
PROJECT_DIR = "/home/dinesh/data-engineering-project/retail-analytics-elt-pipeline"
DBT_DIR = f"{PROJECT_DIR}/dbt_project"
VENV_BIN = "/home/dinesh/data-engineering-project/venv/bin"

default_args = {
    "owner": "dinesh",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="retail_analytics_elt_pipeline",
    description="End-to-end ELT: PostgreSQL -> dlt -> Snowflake -> dbt (SCD2 & Star Schema)",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule="@daily",          # Runs once every day at midnight UTC
    catchup=False,              # Prevents backfilling old missed dates on startup
    max_active_runs=1,          # Ensures two pipeline runs never overlap
    tags=["elt", "dlt", "dbt", "snowflake"],
) as dag:

    # Task 1: Incremental Extract & Merge from PostgreSQL to Snowflake RAW
    ingest_postgres_to_snowflake = BashOperator(
        task_id="ingest_postgres_to_snowflake",
        bash_command=f"cd {PROJECT_DIR} && {VENV_BIN}/python3 -m pipeline.postgres_to_snowflake",
    )

    # Task 2: Build Staging Views (cleans & standardizes RAW)
    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=f"cd {DBT_DIR} && {VENV_BIN}/dbt run --select staging",
    )

    # Task 3: Capture SCD Type 2 Historical Changes in SNAPSHOTS
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"cd {DBT_DIR} && {VENV_BIN}/dbt snapshot",
    )

    # Task 4: Build Intermediate Views & Star Schema Mart Tables
    dbt_run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=f"cd {DBT_DIR} && {VENV_BIN}/dbt run --select intermediate marts",
    )

    # Task 5: Run All 26 Data Quality & Referential Integrity Tests
    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_DIR} && {VENV_BIN}/dbt test",
    )

    # Strict End-to-End Dependency Chain
    ingest_postgres_to_snowflake >> dbt_run_staging >> dbt_snapshot >> dbt_run_marts >> dbt_test
