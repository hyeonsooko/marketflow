from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import timedelta
import sys
import os

sys.path.insert(0, "/opt/airflow")

default_args = {
    "owner": "marketflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="marketflow_pipeline",
    default_args=default_args,
    description="Daily crypto ingestion → processing → Redshift → dbt",
    schedule_interval="0 6 * * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["marketflow", "crypto", "etl"],
) as dag:

    def ingest(**context):
        from ingestion.coingecko_client import run
        run(date=context["ds"])

    t_ingest = PythonOperator(
        task_id="ingest_coingecko",
        python_callable=ingest,
    )

    def run_processing(**context):
        from processing.glue_job import process
        process(date=context["ds"])

    t_glue = PythonOperator(
        task_id="run_glue_processing",
        python_callable=run_processing,
    )

    def load_redshift(**context):
        from load_to_redshift import load
        load(date=context["ds"])

    t_load = PythonOperator(
        task_id="load_to_redshift",
        python_callable=load_redshift,
    )

    t_dbt = BashOperator(
        task_id="run_dbt",
        bash_command=(
            "cd /opt/airflow/dbt/marketflow && "
            "/home/airflow/.local/bin/dbt run --profiles-dir . && "
            "/home/airflow/.local/bin/dbt test --profiles-dir ."
        ),
    )

    t_ingest >> t_glue >> t_load >> t_dbt