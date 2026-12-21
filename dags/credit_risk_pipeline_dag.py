from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

PYSPARK_CONTAINER = "hopeful_jang"

default_args = {
    "owner": "data-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="credit_risk_pyspark_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["credit-risk", "pyspark", "medallion"],
) as dag:
    ingest_bureau = BashOperator(
        task_id="ingest_bureau",
        bash_command=(
            f"docker exec {PYSPARK_CONTAINER} "
            "spark-submit /workspace/run_bureau.py /workspace/data/bureau.csv"
        ),
    )

    ingest_prev_app = BashOperator(
        task_id="ingest_prev_app",
        bash_command=(
            f"docker exec {PYSPARK_CONTAINER} "
            "spark-submit /workspace/run_prev_app.py /workspace/data/previous_application.csv"
        ),
    )

    ingest_installments = BashOperator(
        task_id="ingest_installments",
        bash_command=(
            f"docker exec {PYSPARK_CONTAINER} "
            "spark-submit /workspace/run_installments.py"
        ),
    )

    build_train_dataset = BashOperator(
        task_id="build_train_dataset",
        bash_command=(
            f"docker exec {PYSPARK_CONTAINER} "
            "spark-submit /workspace/build_train_dataset.py"
        ),
    )

    split_dataset = BashOperator(
        task_id="split_dataset",
        bash_command=(
            f"docker exec {PYSPARK_CONTAINER} "
            "spark-submit /workspace/split_dataset.py"
        ),
    )

    [ingest_bureau, ingest_prev_app, ingest_installments] >> build_train_dataset >> split_dataset
