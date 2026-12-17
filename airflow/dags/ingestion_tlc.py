"""DAG d'ingestion batch des données TLC (livrable D2-4, version 0).

Enchaînement : choisir le mois -> sauter s'il est déjà chargé -> télécharger
-> déposer dans HDFS (bronze) -> vérifier les tailles.

Paramètres (« Trigger DAG w/ config » ou ligne de commande) :
  month : AAAA-MM à traiter ; par défaut, le mois de la date d'exécution (ds)
  force : true pour recharger même si le mois est déjà dans HDFS

Exemples :
  airflow dags trigger ingestion_tlc --conf '{"month": "2025-03"}'
  airflow dags trigger ingestion_tlc --conf '{"month": "2025-03", "force": true}'
  airflow dags trigger ingestion_tlc -e 2025-03-15      # relance d'une date passée

Les exécutions quotidiennes d'aujourd'hui (décembre 2026) sautent proprement :
la TLC n'a pas de fichier pour ces mois et le batch du projet couvre janvier à juin 2025.
"""
from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.exceptions import AirflowSkipException
from airflow.models.param import Param
from airflow.operators.python import get_current_context

log = logging.getLogger(__name__)

INGESTION_DIR = os.getenv("INGESTION_DIR", "/opt/ingestion")
RAW_DIR = os.getenv("TLC_RAW_DIR", "/opt/data/raw")
WEBHDFS_URL = os.getenv("WEBHDFS_URL", "http://namenode:9870")


def _use_ingestion_code() -> None:
    """Rend le code d'ingestion importable ; fait dans les tâches pour que le DAG
    s'affiche toujours, et qu'une erreur de montage apparaisse dans le journal de la tâche."""
    if INGESTION_DIR not in sys.path:
        sys.path.insert(0, INGESTION_DIR)


def alert_on_failure(context) -> None:
    """Alerte en cas d'échec définitif d'une tâche (après les reprises).
    Version 0 : message d'erreur dans le journal ; l'envoi d'un courriel ou d'un
    webhook sera décidé avec Mouhamad (étape D3)."""
    ti = context["task_instance"]
    log.error("ALERTE ÉCHEC : DAG %s, tâche %s, date logique %s, tentative %s",
              ti.dag_id, ti.task_id, context.get("ds"), ti.try_number)


@dag(
    dag_id="ingestion_tlc",
    description="Téléchargement TLC et dépôt idempotent dans HDFS (bronze)",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "dieynaba",
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "on_failure_callback": alert_on_failure,
    },
    params={
        "month": Param(None, type=["null", "string"], description="Mois AAAA-MM (défaut : mois de la date)"),
        "force": Param(False, type="boolean", description="Recharger même si déjà présent"),
    },
    tags=["ingestion", "batch", "tlc"],
)
def ingestion_tlc():
    @task
    def resolve_month() -> str:
        _use_ingestion_code()
        from pipeline_tlc import resolve_month as resolve

        ctx = get_current_context()
        month = resolve(ctx["ds"], ctx["params"].get("month"))
        if month is None:
            raise AirflowSkipException(
                "Aucun fichier TLC pour ce mois : le batch couvre janvier à juin 2025 "
                "(utiliser le paramètre month pour choisir un mois).")
        log.info("Mois à traiter : %s", month)
        return month

    @task.short_circuit
    def not_yet_loaded(month: str) -> bool:
        _use_ingestion_code()
        from load_to_hdfs import WebHdfsBackend
        from pipeline_tlc import is_loaded

        if get_current_context()["params"].get("force"):
            log.info("force=true : rechargement de %s", month)
            return True
        if is_loaded(WebHdfsBackend(WEBHDFS_URL), month):
            log.info("%s est déjà dans HDFS : téléchargement et dépôt ignorés (force=false)", month)
            return False
        return True

    @task
    def download(month: str) -> str:
        _use_ingestion_code()
        import download_tlc

        code = download_tlc.main(["--months", month, "--dest", RAW_DIR])
        if code != 0:
            raise RuntimeError(f"échec du téléchargement de {month} (code {code})")
        return month

    @task
    def load_to_hdfs(month: str) -> str:
        _use_ingestion_code()
        import load_to_hdfs as loader

        # La partition de la table des zones est fixe (ZONES_DATE dans load_to_hdfs.py).
        code = loader.main(["--raw", RAW_DIR, "--months", month, "--backend", "webhdfs",
                            "--webhdfs-url", WEBHDFS_URL])
        if code != 0:
            raise RuntimeError(f"échec du dépôt HDFS de {month} (code {code})")
        return month

    @task
    def check_loaded(month: str) -> dict:
        _use_ingestion_code()
        from load_to_hdfs import WebHdfsBackend
        from pipeline_tlc import verify_loaded

        result = verify_loaded(WebHdfsBackend(WEBHDFS_URL), month, Path(RAW_DIR) / "manifest.json")
        log.info("Contrôle réussi : %s", result)
        return result

    month = resolve_month()
    go = not_yet_loaded(month)
    downloaded = download(month)
    loaded = load_to_hdfs(downloaded)
    go >> downloaded
    loaded >> check_loaded(month)


ingestion_tlc()
