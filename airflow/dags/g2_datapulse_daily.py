"""DAG quotidien du groupe 2 : ingestion -> bronze -> silver -> gold -> qualité -> Cassandra.

Créneau : 02:00 UTC. Relancer un mois : airflow dags trigger g2_datapulse_daily --conf '{"month":"2025-03"}'
"""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, Param, get_current_context, task

REPO = "/opt/datapulse/groupes/g2"
HDFS = "hdfs://namenode:8020/datalake/g2"
TLC = "https://d37ci6vzurychx.cloudfront.net"
MONTHS = [f"2025-{m:02d}" for m in range(1, 7)]
MONTH = "{{ ti.xcom_pull(task_ids='resolve_month') }}"
CASSANDRA_ENV = {
    "CASSANDRA_HOST": "{{ conn.g2_cassandra.host }}",
    "CASSANDRA_USERNAME": "{{ conn.g2_cassandra.login }}",
    "CASSANDRA_PASSWORD": "{{ conn.g2_cassandra.password }}",
    "CASSANDRA_KEYSPACE": "g2",
}


def spark_job(task_id, script, args=(), **kwargs):
    """Limites du serveur : 1 exécuteur de 1 Go, driver de 512 Mo, pool « spark »."""
    return SparkSubmitOperator(
        task_id=task_id, application=f"{REPO}/{script}", application_args=list(args), pool="spark",
        driver_memory="512m", executor_memory="1g", executor_cores=1, total_executor_cores=1,
        conf={"spark.sql.shuffle.partitions": "32"}, execution_timeout=timedelta(hours=2), **kwargs)


with DAG(
    "g2_datapulse_daily", start_date=datetime(2026, 12, 1), schedule="0 2 * * *", catchup=False,
    max_active_runs=1, tags=["g2"],
    default_args={"owner": "g2", "retries": 2, "retry_delay": timedelta(minutes=5)},
    params={"month": Param(None, type=["null", "string"], description="AAAA-MM (2025-01 à 2025-06)")},
):
    @task
    def resolve_month() -> str:
        ctx = get_current_context()
        month = ctx["params"].get("month") or (ctx.get("ds") or "")[:7]
        # Hors périmètre (dates de 2026) : on rejoue juin, sans effet de bord (idempotent).
        return month if month in MONTHS else MONTHS[-1]

    download = BashOperator(task_id="ingestion_hdfs", bash_command=f"""
set -euo pipefail
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
fetch() {{  # url dossier_hdfs fichier : ne refait rien si le fichier est déjà là
  if hdfs dfs -test -s "$2/$3"; then echo "déjà présent : $2/$3"; return 0; fi
  curl -fsSL --retry 4 -o "$tmp/$3" "$1"
  hdfs dfs -mkdir -p "$2"
  hdfs dfs -put -f "$tmp/$3" "$2/$3"
}}
M={MONTH}
fetch {TLC}/trip-data/yellow_tripdata_$M.parquet {HDFS}/bronze/yellow_trips/date=$M-01 yellow_tripdata_$M.parquet
fetch {TLC}/misc/taxi_zone_lookup.csv {HDFS}/bronze/taxi_zones/date=2025-01-01 taxi_zone_lookup.csv
""")
    date_arg = ["--date", f"{MONTH}-01"]
    init = spark_job("init_lakehouse", "spark/batch/init_lakehouse.py")
    bronze = spark_job("bronze_load", "spark/batch/bronze_load.py", date_arg)
    silver = spark_job("bronze_to_silver", "spark/batch/bronze_to_silver.py", date_arg)
    gold = spark_job("silver_to_gold", "spark/batch/silver_to_gold.py", date_arg)
    quality = spark_job("quality_checks", "spark/quality/checks.py", date_arg, retries=0)
    load = spark_job("load_cassandra", "serving/load_batch.py", env_vars=CASSANDRA_ENV)

    resolve_month() >> download >> init >> bronze >> silver >> gold >> quality >> load
