"""Vérifie la structure du DAG quotidien complet (ignoré sans Airflow)."""
from pathlib import Path

import pytest

try:
    from airflow.models import DagBag
except ImportError:
    pytest.skip("Airflow n'est pas installé : test du DAG ignoré", allow_module_level=True)

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    d = bag.dags.get("datapulse_daily")
    assert d is not None
    return d


def test_exigences_du_sujet(dag):
    assert dag.catchup is False and dag.max_active_runs == 1
    assert dag.default_args["retries"] >= 1 and dag.default_args["on_failure_callback"]
    assert {"month", "force"} <= set(dag.params.keys())


def test_la_chaine_est_dans_le_bon_ordre(dag):
    chain = ["ingest_done", "init_lakehouse", "bronze_load", "bronze_to_silver", "silver_to_gold",
             "quality_checks", "load_cassandra"]
    for before, after in zip(chain, chain[1:]):
        assert before in dag.get_task(after).upstream_task_ids, f"{after} doit suivre {before}"


def test_un_controle_qualite_en_echec_bloque_le_chargement(dag):
    assert dag.get_task("quality_checks").retries == 0
    assert dag.get_task("quality_checks").downstream_task_ids == {"load_cassandra"}


def test_la_branche_d_ingestion_est_facultative(dag):
    assert dag.get_task("ingest_done").trigger_rule == "none_failed_min_one_success"
    assert {"check_loaded", "skip_ingest"} <= dag.get_task("ingest_done").upstream_task_ids


def test_les_deux_issues_de_la_branche_sont_des_enfants_directs(dag):
    """choose_ingest renvoie « download » ou « skip_ingest » : ils doivent être ses enfants directs,
    sinon le téléchargement s'exécuterait toujours (ou Airflow refuserait la branche)."""
    assert dag.get_task("choose_ingest").downstream_task_ids == {"download", "skip_ingest"}
    assert "choose_ingest" in dag.get_task("download").upstream_task_ids
    assert dag.get_task("load_to_hdfs").upstream_task_ids == {"download"}
    assert dag.get_task("check_loaded").upstream_task_ids == {"load_to_hdfs"}


def test_les_jobs_spark_recoivent_le_mois_en_date(dag):
    for tid, script in (("bronze_load", "bronze_load.py"), ("bronze_to_silver", "bronze_to_silver.py"),
                        ("silver_to_gold", "silver_to_gold.py"), ("quality_checks", "checks.py")):
        cmd = dag.get_task(tid).bash_command
        assert script in cmd and "--date {{ ti.xcom_pull(task_ids='resolve_month') }}-01" in cmd
        assert cmd.startswith("spark-submit --master spark://spark-master:7077")
