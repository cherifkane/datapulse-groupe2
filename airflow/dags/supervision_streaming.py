"""Supervision du job de streaming (livrable D3-2).

Toutes les 5 minutes, vérifie que le streaming a écrit dans Cassandra récemment, en lisant
pipeline_heartbeat.written_at (horloge RÉELLE, indépendante du temps simulé du rejeu).
La tâche échoue (rouge dans Airflow, alerte journalisée) si la dernière écriture date de plus
de max_age_minutes ; une absence de ligne compte aussi comme un échec.

Paramètres (« Trigger DAG w/ config ») :
  job_name         défaut « streaming_indicators »
  max_age_minutes  défaut 5 (le streaming écrit toutes les 30 s)
"""
from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import get_current_context

log = logging.getLogger(__name__)
INGESTION_DIR = os.getenv("INGESTION_DIR", "/opt/ingestion")


def alert_on_failure(context) -> None:
    """Alerte : message dans le journal (courriel ou webhook à décider avec Mouhamad)."""
    ti = context["task_instance"]
    log.error("ALERTE STREAMING : tâche %s en échec (%s). Voir le journal de la tâche.",
              ti.task_id, context.get("exception"))


@dag(
    dag_id="supervision_streaming",
    description="Le streaming écrit-il toujours dans Cassandra ? (pipeline_heartbeat)",
    start_date=datetime(2026, 12, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "dieynaba",
        "retries": 2,                         # concerne les erreurs de connexion à Cassandra
        "retry_delay": timedelta(seconds=30),
        "on_failure_callback": alert_on_failure,
    },
    params={
        "job_name": Param("streaming_indicators", type="string"),
        "max_age_minutes": Param(5, type="number", minimum=1),
    },
    tags=["supervision", "streaming"],
)
def supervision_streaming():
    @task
    def check_heartbeat() -> dict:
        if INGESTION_DIR not in sys.path:
            sys.path.insert(0, INGESTION_DIR)
        import freshness

        p = get_current_context()["params"]
        try:
            result = freshness.check(p["job_name"], float(p["max_age_minutes"]))
        except freshness.StaleHeartbeat as exc:
            # Échec définitif : inutile de réessayer, c'est l'alerte elle-même.
            raise AirflowFailException(str(exc)) from exc
        log.info(result.message)
        return {"job_name": result.job_name, "age_minutes": round(result.age_minutes, 2)}

    check_heartbeat()


supervision_streaming()
