"""Le streaming écrit-il encore dans Cassandra ? (pipeline_heartbeat, horloge réelle)"""
import sys
from datetime import datetime, timedelta

from airflow.sdk import DAG, task
from airflow.sdk.bases.hook import BaseHook

REPO = "/opt/datapulse/groupes/g2"

with DAG("g2_supervision_streaming", start_date=datetime(2026, 12, 1), schedule="*/5 * * * *",
         catchup=False, max_active_runs=1, tags=["g2"],
         default_args={"owner": "g2", "retries": 1, "retry_delay": timedelta(seconds=30)}):
    @task
    def check_heartbeat() -> str:
        sys.path[:0] = [REPO, f"{REPO}/ingestion"]
        import freshness
        from serving.cassandra_client import connect

        conn = BaseHook.get_connection("g2_cassandra")

        def fetch(job):
            cluster, session = connect(conn.host, "g2", conn.login, conn.password)
            try:
                row = session.execute("SELECT written_at FROM pipeline_heartbeat WHERE job_name = %s", (job,)).one()
            finally:
                cluster.shutdown()
            return None if row is None else {"written_at": row.written_at}

        return freshness.check(max_age_minutes=5, fetch=fetch).message   # lève si périmé

    check_heartbeat()
