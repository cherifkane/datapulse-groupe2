#!/usr/bin/env python3
"""Terminal JupyterLab, si Airflow n'a pas Internet : python3 tools/charger_hdfs.py DOSSIER_DES_FICHIERS
Copie les fichiers aux emplacements que les DAG contrôlent : ils ne téléchargent alors plus rien."""
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

BASE = os.getenv("HDFS_BASE", "hdfs://namenode:8020/datalake/g2")


def target(name: str) -> str:
    if name == "taxi_zone_lookup.csv":
        return f"{BASE}/bronze/taxi_zones/date=2025-01-01/{name}"
    month = name.removeprefix("yellow_tripdata_").removesuffix(".parquet")
    if month == "2025-07":
        return f"{BASE}/bronze/replay/{name}"
    return f"{BASE}/bronze/yellow_trips/date={month}-01/{name}"


def main(folder: str) -> int:
    files = sorted(p for p in Path(folder).iterdir() if p.suffix in (".parquet", ".csv"))
    spark = (SparkSession.builder.master("local[1]").appName("g2-chargement")
             .config("spark.driver.memory", "512m").config("spark.ui.enabled", "false").getOrCreate())
    jvm, conf = spark._jvm, spark._jsc.hadoopConfiguration()
    for f in files:
        dest = jvm.org.apache.hadoop.fs.Path(target(f.name))
        fs = dest.getFileSystem(conf)
        if fs.exists(dest) and fs.getFileStatus(dest).getLen() == f.stat().st_size:
            print(f"déjà présent : {f.name}")
            continue
        fs.copyFromLocalFile(False, True, jvm.org.apache.hadoop.fs.Path(f.resolve().as_uri()), dest)
        print(f"copié : {f.name} -> {dest}")
    spark.stop()
    return 0 if files else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))