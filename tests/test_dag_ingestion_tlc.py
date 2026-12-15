"""Vérifie que le DAG se charge sans erreur et respecte les exigences (ignoré sans Airflow)."""
from pathlib import Path

import pytest

try:
    from airflow.models import DagBag
except ImportError:  # Airflow absent (ou dossier airflow/ du dépôt pris pour le paquet)
    pytest.skip("Airflow n'est pas installé : test du DAG ignoré", allow_module_level=True)

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"


def test_le_dag_se_charge_et_respecte_les_exigences():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags.get("ingestion_tlc")
    assert dag is not None
    assert dag.catchup is False and dag.max_active_runs == 1
    assert dag.default_args["retries"] >= 1
    assert {"resolve_month", "not_yet_loaded", "download", "load_to_hdfs", "check_loaded"} <= set(dag.task_ids)
    assert {"month", "force"} <= set(dag.params.keys())
    assert "load_to_hdfs" in dag.get_task("check_loaded").upstream_task_ids
    assert "not_yet_loaded" in dag.get_task("download").upstream_task_ids
