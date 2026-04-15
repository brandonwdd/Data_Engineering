from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="amazon_reviews_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["amazon", "data-platform"],
) as dag:
    run_pipeline = BashOperator(
        task_id="run_pipeline",
        bash_command="cd /opt/airflow/project && python src/orchestration/run_pipeline.py",
    )

    run_pipeline
