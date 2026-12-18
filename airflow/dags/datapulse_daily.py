"""DAG quotidien complet DataPulse (livrable D3-1).

Chaîne : mois -> (téléchargement + dépôt HDFS si nécessaire) -> init lakehouse -> bronze -> silver
-> gold -> contrôles qualité -> chargement Cassandra.

Paramètres (« Trigger DAG w/ config ») :
  month : AAAA-MM à traiter ; par défaut, le mois de la date d'exécution (ds)
  force : true pour retélécharger et redéposer dans HDFS même si le mois y est déjà
          (les jobs Spark, eux, sont rejoués à chaque exécution : ils remplacent la partition du mois)

Exemples :
  airflow dags trigger datapulse_daily --conf '{"month": "2025-03"}'
  airflow dags trigger datapulse_daily --conf '{"month": "2025-03", "force": true}'
  airflow dags trigger datapulse_daily -e 2025-03-15        # relance d'une date passée

Les exécutions quotidiennes d'aujourd'hui (décembre 2026) sautent : la TLC n'a pas de fichier pour
ces mois et le batch du projet couvre janvier à juin 2025.

Le chargement Cassandra (serving/load_batch.py de Mouhamad) n'existe pas encore : la tâche
`load_cassandra` est un emplacement vide, à remplacer par un spark-submit dès que le script est sur dev.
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
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import get_current_context

log = logging.getLogger(__name__)

INGESTION_DIR = os.getenv("INGESTION_DIR", "/opt/ingestion")
RAW_DIR = os.getenv("TLC_RAW_DIR", "/opt/data/raw")
WEBHDFS_URL = os.getenv("WEBHDFS_URL", "http://namenode:9870")
MONTH = "{{ ti.xcom_pull(task_ids='resolve_month') }}"   # AAAA-MM, calculé par la première tâche


def _use_ingestion_code() -> None:
    if INGESTION_DIR not in sys.path:
        sys.path.insert(0, INGESTION_DIR)


def alert_on_failure(context) -> None:
    """Alerte après échec définitif (version 0 : journal ; courriel ou webhook à décider en équipe)."""
    ti = context["task_instance"]
    log.error("ALERTE ÉCHEC : DAG %s, tâche %s, date logique %s, tentative %s",
              ti.dag_id, ti.task_id, context.get("ds"), ti.try_number)


def spark_task(task_id: str, script: str, *args: str, retries: int | None = None) -> BashOperator:
    _use_ingestion_code()
    from pipeline_tlc import spark_submit_cmd  # noqa: PLC0415

    extra = {} if retries is None else {"retries": retries}
    return BashOperator(task_id=task_id, bash_command=spark_submit_cmd(script, *args),
                        execution_timeout=timedelta(minutes=45), **extra)


@dag(
    dag_id="datapulse_daily",
    description="Ingestion, bronze, silver, gold, contrôles qualité, chargement de la restitution",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "dieynaba",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "on_failure_callback": alert_on_failure,
    },
    params={
        "month": Param(None, type=["null", "string"], description="Mois AAAA-MM (défaut : mois de la date)"),
        "force": Param(False, type="boolean", description="Retélécharger et redéposer dans HDFS"),
    },
    tags=["batch", "lakehouse", "quotidien"],
)
def datapulse_daily():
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
        return month

    @task.branch
    def choose_ingest(month: str) -> str:
        """Évite de retélécharger 60 à 80 Mo si le mois est déjà dans HDFS (sauf force=true)."""
        _use_ingestion_code()
        from load_to_hdfs import WebHdfsBackend
        from pipeline_tlc import is_loaded

        if get_current_context()["params"].get("force"):
            return "download"
        return "skip_ingest" if is_loaded(WebHdfsBackend(WEBHDFS_URL), month) else "download"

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

        return verify_loaded(WebHdfsBackend(WEBHDFS_URL), month, Path(RAW_DIR) / "manifest.json")

    month = resolve_month()
    branch = choose_ingest(month)
    skip_ingest = EmptyOperator(task_id="skip_ingest")
    dl = download(month)
    ingested = check_loaded(load_to_hdfs(dl))
    ingest_done = EmptyOperator(task_id="ingest_done", trigger_rule="none_failed_min_one_success")
    # `download` doit être un enfant DIRECT de la branche : c'est son task_id que choose_ingest renvoie.
    branch >> [dl, skip_ingest]
    [ingested, skip_ingest] >> ingest_done

    date_arg = ("--date", f"{MONTH}-01")
    init_lakehouse = spark_task("init_lakehouse", "batch/init_lakehouse.py")
    bronze = spark_task("bronze_load", "batch/bronze_load.py", *date_arg)
    silver = spark_task("bronze_to_silver", "batch/bronze_to_silver.py", *date_arg)
    gold = spark_task("silver_to_gold", "batch/silver_to_gold.py", *date_arg)
    # Un contrôle en échec n'est pas transitoire : pas de reprise, la tâche rouge bloque la suite.
    quality = spark_task("quality_checks", "quality/checks.py", *date_arg, retries=0)
    load_cassandra = EmptyOperator(task_id="load_cassandra")   # à remplacer : serving/load_batch.py

    ingest_done >> init_lakehouse >> bronze >> silver >> gold >> quality >> load_cassandra


datapulse_daily()
