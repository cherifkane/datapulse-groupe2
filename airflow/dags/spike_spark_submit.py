"""DAG jetable : prouve qu'Airflow sait lancer un job Spark sur le cluster (D10)."""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="spike_spark_submit",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["spike"],
) as dag:
    BashOperator(
        task_id="submit_smoke",
        bash_command=(
            "spark-submit --master spark://spark-master:7077 --deploy-mode client "
            "--driver-memory 512m --executor-memory 512m --total-executor-cores 1 "
            "/opt/jobs/batch/smoke_submit.py"
        ),
    )
