from pathlib import Path

from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime, timedelta

# SQL templates live next to the DAG so the scheduler/webserver can load them from the dags volume.
_DAG_DIR = Path(__file__).resolve().parent
_SQL_DIR = _DAG_DIR / "sql"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    "Apex_Superstore_ETL_snowflake",
    default_args=default_args,
    description="ETL",
    schedule_interval=timedelta(days=1),
    start_date=datetime(2026, 4, 1),
    catchup=False,
    tags=["snowflake"],
    template_searchpath=[str(_SQL_DIR)],
) as dag:

    run_bronze_job = SnowflakeOperator(
        task_id="run_bronze_job",
        snowflake_conn_id="snowflake_default",
        sql="bronze_job.sql",
    )

    run_init_schemas_and_stages = SnowflakeOperator(
        task_id="run_init_schemas_and_stages",
        snowflake_conn_id="snowflake_default",
        sql="init_schemas_and_stage.sql",
    )

    run_silver_job = SnowflakeOperator(
        task_id="run_silver_job",
        snowflake_conn_id="snowflake_default",
        sql="silver_job.sql",
    )

    run_gold_job = SnowflakeOperator(
        task_id="run_gold_job",
        snowflake_conn_id="snowflake_default",
        sql="gold_job.sql",
    )

    run_init_schemas_and_stages >> run_bronze_job >> run_silver_job >> run_gold_job
