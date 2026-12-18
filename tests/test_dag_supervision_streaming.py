"""Vérifie que le DAG de supervision se charge (ignoré sans Airflow)."""
from pathlib import Path

import pytest

try:
    from airflow.models import DagBag
except ImportError:
    pytest.skip("Airflow n'est pas installé : test du DAG ignoré", allow_module_level=True)

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"


def test_le_dag_de_supervision_se_charge():
    bag = DagBag(dag_folder=str(DAGS), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.dags.get("supervision_streaming")
    assert dag is not None
    assert dag.catchup is False and dag.max_active_runs == 1
    assert dag.schedule_interval == "*/5 * * * *"
    assert "check_heartbeat" in dag.task_ids
    assert {"job_name", "max_age_minutes"} <= set(dag.params.keys())
