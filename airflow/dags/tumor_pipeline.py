from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJECT = "/opt/airflow/project"
VENV = "/opt/airflow/pipeline_venv/bin"

with DAG(
    dag_id="tumor_pipeline",
    start_date=datetime(2026, 10, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=30),
    },
):
    ingest = BashOperator(
        task_id="ingest",
        bash_command=f"cd {PROJECT} && {VENV}/python ingest/ingest.py",
    )
    dbt_run = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT}/dbt_project && {VENV}/dbt build --profiles-dir .",
    )
    publish = BashOperator(
        task_id="publish_ml_dataset",
        bash_command=f"cd {PROJECT} && {VENV}/python -m scripts.export_ml_dataset",
    )
    ingest >> dbt_run >> publish