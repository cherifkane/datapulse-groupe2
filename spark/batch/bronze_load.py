"""HDFS -> tables bronze (L2-2). Données telles que reçues, idempotent.

    spark-submit spark/batch/bronze_load.py --date 2025-03-01

* `--date` désigne le MOIS qui contient la date (D2) : 2025-03-17 charge mars.
* Lit  /datalake/g2/bronze/yellow_trips/date=2025-03-01/*.parquet  (déposé par Dieynaba)
  et   /datalake/g2/bronze/taxi_zones/date=*/*.csv  (dernier dépôt)
* Idempotence : le contenu de la partition `_ingest_date = 2025-03-01` est
  remplacé en UN instantané Iceberg. Relancer = même nombre de lignes.
"""
import argparse
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from pyspark.sql import functions as F  # noqa: E402

from io_utils import month_bounds, replace_where  # noqa: E402
from session import get_spark  # noqa: E402
from transforms import normalize_trip_columns, normalize_zone_columns  # noqa: E402

log = logging.getLogger("datapulse.bronze")
DEFAULT_ROOT = os.getenv("HDFS_BRONZE_ROOT", "hdfs://namenode:8020/datalake/g2/bronze")


def read_trips(spark, root: str, month_start):
    path = f"{root}/yellow_trips/date={month_start.isoformat()}/*.parquet"
    raw = spark.read.parquet(path)
    df = normalize_trip_columns(raw)
    return df.withColumn(
        "_source_file", F.regexp_extract(F.input_file_name(), r"[^/]+$", 0)
    ).withColumn("_ingest_date", F.lit(month_start).cast("date"))


def read_zones(spark, root: str):
    """Garde uniquement le dépôt le plus récent (date=... maximale)."""
    raw = spark.read.option("header", True).csv(f"{root}/taxi_zones/date=*/*.csv")
    df = normalize_zone_columns(raw).withColumn(
        "_source_file", F.regexp_extract(F.input_file_name(), r"[^/]+$", 0)
    ).withColumn("_dep", F.regexp_extract(F.input_file_name(), r"date=([0-9-]+)", 1))
    latest = df.agg(F.max("_dep")).first()[0]
    return (
        df.filter(F.col("_dep") == latest)
        .withColumn("_ingest_date", F.to_date("_dep"))
        .drop("_dep")
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--date", required=True, help="AAAA-MM-JJ ; le mois qui contient cette date est chargé")
    ap.add_argument("--root", default=DEFAULT_ROOT, help="racine HDFS de la zone bronze")
    ap.add_argument("--skip-zones", action="store_true")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO)

    month_start, _ = month_bounds(a.date)
    spark = get_spark(f"bronze_load_{month_start}")

    trips = read_trips(spark, a.root, month_start)
    replace_where(spark, trips, "g2_bronze.yellow_trips_raw", F.col("_ingest_date") == F.lit(month_start))
    n = spark.table("g2_bronze.yellow_trips_raw").filter(F.col("_ingest_date") == F.lit(month_start)).count()
    log.info("g2_bronze.yellow_trips_raw : %d lignes pour le mois %s", n, month_start)

    if not a.skip_zones:
        zones = read_zones(spark, a.root)
        replace_where(spark, zones, "g2_bronze.taxi_zones_raw")  # 265 lignes : remplacement complet
        log.info("g2_bronze.taxi_zones_raw : %d lignes", spark.table("g2_bronze.taxi_zones_raw").count())
    spark.stop()


if __name__ == "__main__":
    main()
