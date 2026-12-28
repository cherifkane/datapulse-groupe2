"""Fixtures partagées : SparkSession locale (sans Iceberg) et fabrique de courses.

`pytest tests/` doit réussir sur une machine vierge : il faut Java 11/17/21 et
`pip install -r requirements-dev.txt`. Aucun service Docker n'est nécessaire,
car les tests ne touchent que les transformations pures (spark/batch/transforms.py).
"""
import sys
from datetime import date, datetime
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "spark" / "batch"))

from transforms import bronze_trip_schema  # noqa: E402

MONTH = date(2025, 3, 1)
ALL_ZONES = list(range(1, 266))


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]").appName("datapulse-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.hadoop.fs.defaultFS", "file:///")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def _base_row():
    """Une course parfaitement valide (mercredi 5 mars 2025, 08:10, 15 min)."""
    return {
        "vendorid": 1,
        "tpep_pickup_datetime": datetime(2025, 3, 5, 8, 10, 0),
        "tpep_dropoff_datetime": datetime(2025, 3, 5, 8, 25, 0),
        "passenger_count": 1, "trip_distance": 2.5, "ratecodeid": 1,
        "store_and_fwd_flag": "N", "pulocationid": 161, "dolocationid": 237,
        "payment_type": 1, "fare_amount": 14.0, "extra": 0.0, "mta_tax": 0.5,
        "tip_amount": 3.0, "tolls_amount": 0.0, "improvement_surcharge": 1.0,
        "total_amount": 18.5, "congestion_surcharge": 2.5, "airport_fee": 0.0,
        "cbd_congestion_fee": 0.0,
        "_source_file": "yellow_tripdata_2025-03.parquet", "_ingest_date": MONTH,
    }


@pytest.fixture
def make_bronze(spark):
    """make_bronze([{...surcharges...}, ...]) -> DataFrame au schéma bronze."""
    schema = bronze_trip_schema()

    def _make(overrides_list):
        rows = []
        for ov in overrides_list:
            r = _base_row()
            r.update(ov)
            rows.append(tuple(r[f.name] for f in schema.fields))
        return spark.createDataFrame(rows, schema)

    return _make
