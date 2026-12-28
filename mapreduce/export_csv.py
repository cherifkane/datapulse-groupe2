"""Exporte g2_silver.yellow_trips en CSV (sans en-tête) vers HDFS.

Hadoop Streaming ne lit pas Parquet/Iceberg : MapReduce et Spark lisent donc
le MÊME CSV, pour que la comparaison soit équitable.
    spark-submit mapreduce/export_csv.py --out hdfs://namenode:8020/datalake/tmp/mr_input
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark", "batch"))
from pyspark.sql import functions as F  # noqa: E402
from session import get_spark  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    spark = get_spark("export_csv_mapreduce")
    df = spark.table("g2_silver.yellow_trips").select(
        "pu_location_id",
        F.date_format("pickup_ts", "yyyy-MM-dd HH:mm:ss").alias("pickup_ts"),
        F.col("duration_s").alias("duree_s"),
        F.col("trip_distance_mi").alias("distance_mi"),
    )
    df.write.mode("overwrite").option("header", "false").csv(a.out)
    print("lignes exportées :", spark.read.csv(a.out).count())


if __name__ == "__main__":
    main()
