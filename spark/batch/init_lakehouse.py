"""Crée espaces de noms et tables Iceberg en exécutant sql/00..03 (idempotent :
CREATE ... IF NOT EXISTS). À lancer une fois, puis en première tâche du DAG.

    spark-submit spark/batch/init_lakehouse.py [--sql-dir sql]
"""
import argparse
import os
import re
import sys

sys.path.insert(0, os.path.dirname(__file__))
from session import get_spark  # noqa: E402

FILES = ["00_catalog.sql", "01_ddl_bronze.sql", "02_ddl_silver.sql", "03_ddl_gold.sql"]


def statements(text: str):
    text = re.sub(r"--[^\n]*", "", text)  # retire les commentaires
    return [s.strip() for s in text.split(";") if s.strip()]


def default_sql_dir():
    """SQL_DIR (variable d'environnement), sinon ../../sql du dépôt, sinon /opt/sql (conteneur Airflow)."""
    candidates = [os.getenv("SQL_DIR"), os.path.join(os.path.dirname(__file__), "..", "..", "sql"), "/opt/sql"]
    for c in candidates:
        if c and os.path.isfile(os.path.join(c, FILES[0])):
            return c
    return candidates[1]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sql-dir", default=default_sql_dir())
    a = ap.parse_args()
    spark = get_spark("init_lakehouse")
    for f in FILES:
        with open(os.path.join(a.sql_dir, f)) as fh:
            for st in statements(fh.read()):
                spark.sql(st)
        print("OK", f)
    for ns in ("g2_bronze", "g2_silver", "g2_gold"):
        print(ns, [r.tableName for r in spark.sql(f"SHOW TABLES IN {ns}").collect()])
    spark.stop()


if __name__ == "__main__":
    main()
