"""Tests de la logique pure du DAG d'ingestion (sans Airflow)."""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))
import pipeline_tlc as p  # noqa: E402


class FakeHdfs:
    def __init__(self, files=None):
        self.files = files or {}

    def ls(self, path):
        return self.files.get(path, {})


def test_resolve_month_utilise_le_parametre_en_priorite():
    assert p.resolve_month("2026-12-13", "2025-03") == "2025-03"


def test_resolve_month_depuis_la_date_pour_une_relance_passee():
    assert p.resolve_month("2025-03-17", None) == "2025-03"


def test_resolve_month_hors_perimetre_donne_none():
    assert p.resolve_month("2026-12-13", None) is None   # exécution quotidienne d'aujourd'hui
    assert p.resolve_month("2026-12-13", "2025-07") is None  # juillet = rejeu, pas de batch


def test_is_loaded():
    f = "yellow_tripdata_2025-03.parquet"
    assert p.is_loaded(FakeHdfs({p.partition_path("2025-03"): {f: 100}}), "2025-03")
    assert not p.is_loaded(FakeHdfs(), "2025-03")
    assert not p.is_loaded(FakeHdfs({p.partition_path("2025-03"): {f: 0}}), "2025-03")


def _manifest(tmp_path, size):
    m = tmp_path / "manifest.json"
    m.write_text(json.dumps({"files": [{"file": "yellow_tripdata_2025-03.parquet", "bytes": size, "rows": 7}]}))
    return m


def test_verify_loaded_ok(tmp_path):
    hdfs = FakeHdfs({p.partition_path("2025-03"): {"yellow_tripdata_2025-03.parquet": 100}})
    assert p.verify_loaded(hdfs, "2025-03", _manifest(tmp_path, 100))["bytes"] == 100


def test_verify_loaded_detecte_une_taille_differente(tmp_path):
    hdfs = FakeHdfs({p.partition_path("2025-03"): {"yellow_tripdata_2025-03.parquet": 99}})
    with pytest.raises(RuntimeError):
        p.verify_loaded(hdfs, "2025-03", _manifest(tmp_path, 100))


def test_verify_loaded_fichier_absent_de_hdfs(tmp_path):
    with pytest.raises(RuntimeError):
        p.verify_loaded(FakeHdfs(), "2025-03", _manifest(tmp_path, 100))


def test_spark_submit_cmd_par_defaut():
    cmd = p.spark_submit_cmd("batch/bronze_load.py", "--date", "2025-03-01")
    assert cmd.startswith("spark-submit --master spark://spark-master:7077 --deploy-mode client")
    assert "--executor-memory 1g" in cmd and "--total-executor-cores 2" in cmd
    assert cmd.endswith("/opt/jobs/batch/bronze_load.py --date 2025-03-01")


def test_spark_submit_cmd_parametres_explicites():
    cmd = p.spark_submit_cmd("quality/checks.py", executor_memory="512m", cores=1, driver_memory="512m")
    assert "--executor-memory 512m" in cmd and "--total-executor-cores 1" in cmd
    assert "--driver-memory 512m" in cmd


def test_spark_submit_cmd_conserve_les_modeles_jinja():
    cmd = p.spark_submit_cmd("batch/silver_to_gold.py", "--date", "{{ ti.xcom_pull(task_ids='resolve_month') }}-01")
    assert "{{ ti.xcom_pull(task_ids='resolve_month') }}-01" in cmd
