"""Même indicateur que mapper.py/reducer.py, calculé avec Spark (DataFrame).

    spark-submit mapreduce/spark_compare.py --input <csv HDFS> --output <dossier HDFS>
Sortie : lignes `<jour_iso>-<heure>\t<nb>` (même format que le job MapReduce,
ce qui permet de comparer les deux résultats avec diff).
"""
import argparse
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark", "batch"))
from pyspark.sql import functions as F  # noqa: E402
from session import get_spark  # noqa: E402
from transforms import iso_dow  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    a = ap.parse_args()
    spark = get_spark("spark_compare", with_catalog=False)
    df = spark.read.csv(a.input, schema="pu_location_id INT, pickup_ts TIMESTAMP, duree_s INT, distance_mi DOUBLE")
    out = (
        df.groupBy(iso_dow(F.col("pickup_ts")).alias("d"), F.hour("pickup_ts").alias("h"))
        .agg(F.count("*").alias("n"))
        .select(F.format_string("%d-%02d\t%d", "d", "h", "n").alias("v"))
    )
    out.coalesce(1).write.mode("overwrite").text(a.output)


if __name__ == "__main__":
    main()
