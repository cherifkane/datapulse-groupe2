"""Les DAG se chargent et respectent les conventions du serveur (ignoré sans Airflow)."""
from pathlib import Path

import pytest

try:
    from airflow.dag_processing.dagbag import DagBag
except ImportError:
    pytest.skip("Airflow n'est pas installé", allow_module_level=True)

DAGS = Path(__file__).resolve().parents[1] / "airflow" / "dags"


def test_dags():
    bag = DagBag(dag_folder=str(DAGS))
    assert not bag.import_errors, bag.import_errors
    assert set(bag.dags) == {"g2_datapulse_daily", "g2_preparer_rejeu", "g2_mapreduce",
                             "g2_supervision_streaming", "g2_diagnostic"}
    for dag in bag.dags.values():
        assert "g2" in dag.tags and dag.catchup is False
    daily = bag.dags["g2_datapulse_daily"]
    assert daily.get_task("load_cassandra").upstream_task_ids == {"quality_checks"}
    assert all(t.pool == "spark" for t in daily.tasks if type(t).__name__ == "SparkSubmitOperator")
