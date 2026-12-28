"""Juillet 2025 (Parquet) -> événements triés en CSV gzip, lisibles par le producteur.

Le producteur du serveur n'a ni pyarrow ni numpy et dispose de 192 Mo : le tri se fait ici.
Colonnes : t (s), type (0 prise en charge, 1 dépose), id, pu, do, durée, distance, montant.
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from pyspark.sql import functions as F  # noqa: E402

from session import get_spark  # noqa: E402

BASE = "hdfs://namenode:8020/datalake/g2"


def build_events(df):
    pu, do = F.col("tpep_pickup_datetime"), F.col("tpep_dropoff_datetime")
    trips = (df.filter(pu.isNotNull() & do.isNotNull()
                       & F.col("PULocationID").isNotNull() & F.col("DOLocationID").isNotNull()
                       & (pu >= F.lit("2025-07-01").cast("timestamp"))
                       & (do < F.lit("2025-08-01").cast("timestamp")) & (do > pu))
             .select(F.unix_timestamp(pu).alias("start"), F.unix_timestamp(do).alias("end"),
                     F.monotonically_increasing_id().alias("id"),
                     F.col("PULocationID").cast("int").alias("pu"), F.col("DOLocationID").cast("int").alias("do"),
                     F.round(F.nanvl(F.col("trip_distance").cast("double"), F.lit(None)), 2).alias("dist"),
                     F.round(F.nanvl(F.col("total_amount").cast("double"), F.lit(None)), 2).alias("amt")))
    empty = F.lit(None).cast("string")
    pickups = trips.select(F.col("start").alias("t"), F.lit(0).alias("type"), "id", "pu",
                           empty.alias("do"), empty.alias("dur"), empty.alias("dist"), empty.alias("amt"))
    drops = trips.select(F.col("end").alias("t"), F.lit(1).alias("type"), "id", "pu",
                         F.col("do").cast("string"), (F.col("end") - F.col("start")).cast("string").alias("dur"),
                         F.col("dist").cast("string"), F.col("amt").cast("string"))
    return pickups.unionByName(drops)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default=f"{BASE}/bronze/replay/yellow_tripdata_2025-07.parquet")
    ap.add_argument("--output", default=f"{BASE}/replay")
    ap.add_argument("--parts", type=int, default=64)
    a = ap.parse_args()
    spark = get_spark("prepare_replay", with_catalog=False)
    events = build_events(spark.read.parquet(a.input))
    (events.repartitionByRange(a.parts, "t").sortWithinPartitions("t", "type", "id")
     .write.mode("overwrite").option("compression", "gzip").option("emptyValue", "").csv(a.output))
    spark.stop()


if __name__ == "__main__":
    main()
