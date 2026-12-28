"""Diagnostic à lancer une fois sur le serveur : ce que les tâches Airflow peuvent réellement faire."""
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task
from airflow.sdk.bases.hook import BaseHook

with DAG("g2_diagnostic", start_date=datetime(2026, 12, 1), schedule=None, catchup=False, tags=["g2"]):
    BashOperator(task_id="outils", bash_command="""
for c in hdfs hadoop spark-submit curl python3; do command -v $c >/dev/null && echo "OK    $c" || echo "ABSENT $c"; done
[ -f "$HADOOP_STREAMING_JAR" ] && echo "OK    HADOOP_STREAMING_JAR" || echo "ABSENT HADOOP_STREAMING_JAR"
[ -d /opt/datapulse/groupes/g2/airflow ] && echo "OK    dépôt" || echo "ABSENT dépôt"
hdfs dfs -ls /datalake/g2 && echo "OK    lecture HDFS" || echo "ECHEC lecture HDFS"
curl -sfI -m 20 https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv >/dev/null \
  && echo "OK    Internet" || echo "ECHEC Internet"
""")

    @task
    def connexions() -> None:
        try:
            import cassandra  # noqa: F401
            print("OK    cassandra-driver")
        except ImportError:
            print("ABSENT cassandra-driver")
        for name in ("spark_default", "g2_cassandra"):
            try:
                BaseHook.get_connection(name)        # on n'affiche jamais son contenu
                print(f"OK    connexion {name}")
            except Exception as exc:
                print(f"ABSENT connexion {name} ({type(exc).__name__})")

    connexions()