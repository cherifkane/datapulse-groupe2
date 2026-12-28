"""DAG manuels : préparation du rejeu et comparaison MapReduce / Spark."""
from datetime import datetime, timedelta

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

REPO = "/opt/datapulse/groupes/g2"
HDFS = "hdfs://namenode:8020/datalake/g2"
JULY = "yellow_tripdata_2025-07.parquet"
SUBMIT = ("spark-submit --master spark://spark-master:7077 --driver-memory 512m "
          "--executor-memory 1g --total-executor-cores 1")
LIMITS = dict(pool="spark", driver_memory="512m", executor_memory="1g", executor_cores=1,
              total_executor_cores=1, execution_timeout=timedelta(hours=2))
COMMON = dict(start_date=datetime(2026, 12, 1), schedule=None, catchup=False, max_active_runs=1, tags=["g2"])

with DAG("g2_preparer_rejeu", **COMMON):
    fetch = BashOperator(task_id="juillet_vers_hdfs", retries=2, bash_command=f"""
set -euo pipefail
hdfs dfs -mkdir -p {HDFS}/bronze/replay {HDFS}/replay_state
hdfs dfs -chmod 777 {HDFS}/replay_state
if ! hdfs dfs -test -s {HDFS}/bronze/replay/{JULY}; then
  tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
  curl -fsSL --retry 4 -o $tmp/{JULY} https://d37ci6vzurychx.cloudfront.net/trip-data/{JULY}
  hdfs dfs -put -f $tmp/{JULY} {HDFS}/bronze/replay/{JULY}
fi
""")
    fetch >> SparkSubmitOperator(task_id="trier_les_evenements",
                                 application=f"{REPO}/spark/batch/prepare_replay.py", **LIMITS)

with DAG("g2_mapreduce", **COMMON):
    export = SparkSubmitOperator(task_id="export_csv", application=f"{REPO}/mapreduce/export_csv.py",
                                 application_args=["--out", f"{HDFS}/tmp/mr_input"], **LIMITS)
    mapreduce = BashOperator(task_id="mapreduce", pool="spark", bash_command=f"""
set -euo pipefail
export HADOOP_CLIENT_OPTS=-Xmx512m
hdfs dfs -rm -r -f -skipTrash {HDFS}/mapreduce/sortie
t0=$(date +%s)
hadoop jar $HADOOP_STREAMING_JAR -files {REPO}/mapreduce/mapper.py,{REPO}/mapreduce/reducer.py \\
  -mapper 'python3 mapper.py' -combiner 'python3 reducer.py' -reducer 'python3 reducer.py' \\
  -input {HDFS}/tmp/mr_input -output {HDFS}/mapreduce/sortie
echo "DUREE_MAPREDUCE_S=$(( $(date +%s) - t0 ))"
""")
    spark = BashOperator(task_id="spark", pool="spark", bash_command=f"""
set -euo pipefail
t0=$(date +%s)
{SUBMIT} {REPO}/mapreduce/spark_compare.py --input {HDFS}/tmp/mr_input --output {HDFS}/mapreduce/spark
echo "DUREE_SPARK_S=$(( $(date +%s) - t0 ))"
""")
    compare = BashOperator(task_id="resultats_identiques", bash_command=f"""
set -euo pipefail
diff <(hdfs dfs -cat {HDFS}/mapreduce/sortie/part-* | sort) <(hdfs dfs -cat {HDFS}/mapreduce/spark/part-* | sort)
echo "OK : résultats identiques"
""")
    export >> mapreduce >> spark >> compare
