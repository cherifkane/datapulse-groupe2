"""
Fixtures partagées par les tests du flux (tests/test_producer_*.py, tests/test_streaming_*.py).

Importer explicitement dans chaque module :
    from streaming_fixtures import sample_parquet, spark_streaming  # noqa: F401
Ce fichier ajoute aussi ingestion/ et spark/streaming/ au chemin d'import, pour que
``import producer`` et ``import stream_common`` fonctionnent sans installation.
"""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
for sub in ("ingestion", "ingestion/tools", "spark/streaming"):
    p = str(ROOT / sub)
    if p not in sys.path:
        sys.path.insert(0, p)


@pytest.fixture(scope="session")
def sample_parquet(tmp_path_factory):
    """Petit faux mois de juillet 2025 au schéma TLC (20 000 courses, quelques anomalies)."""
    import pyarrow.parquet as pq
    import make_sample_month

    path = tmp_path_factory.mktemp("replay") / "yellow_tripdata_2025-07.parquet"
    pq.write_table(make_sample_month.make(20000), path)
    return str(path)


@pytest.fixture(scope="session")
def spark_streaming():
    """Session Spark locale (même réglage de fuseau que le vrai job : UTC, on ne convertit jamais)."""
    pyspark_sql = pytest.importorskip("pyspark.sql")
    spark = (pyspark_sql.SparkSession.builder.master("local[2]").appName("datapulse-tests")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false")
             .config("spark.hadoop.fs.defaultFS", "file:///")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.driver.host", "127.0.0.1")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()
