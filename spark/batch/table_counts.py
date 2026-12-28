"""Nombre de lignes de chaque table par zone (L3-1) : bronze, silver, gold.
Utilisable seul, par le DAG (contrôle qualité) ou pour alimenter verify.sh.

    spark-submit spark/batch/table_counts.py [--json mesures/lignes_par_zone.json]
"""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from session import get_spark  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--json")
    a = ap.parse_args()
    spark = get_spark("table_counts")
    out = {}
    for ns in ("g2_bronze", "g2_silver", "g2_gold"):
        out[ns] = {}
        for t in [r.tableName for r in spark.sql(f"SHOW TABLES IN {ns}").collect()]:
            out[ns][t] = spark.table(f"{ns}.{t}").count()
            print(f"{ns}.{t:<28} {out[ns][t]:>14,}".replace(",", " "))
    if a.json:
        with open(a.json, "w") as fh:
            json.dump(out, fh, indent=2)
    spark.stop()


if __name__ == "__main__":
    main()
