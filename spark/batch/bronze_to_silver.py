"""bronze -> silver (L2-3) : typage, dédoublonnage, valeurs manquantes, quarantaine.

    spark-submit spark/batch/bronze_to_silver.py --date 2025-03-01

Écrit, pour le mois de --date et de façon idempotente :
  g2_silver.yellow_trips     courses conservées
  g2_silver.trip_quarantine  courses rejetées + motif_rejet
  g2_silver.regles_rapport   % de lignes conservées après chaque règle (pour le rapport)
Le job échoue (code != 0) si des lignes se perdent entre bronze, silver et quarantaine.
"""
import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(__file__))
from pyspark.sql import functions as F  # noqa: E402

from io_utils import month_bounds, replace_where  # noqa: E402
from session import get_spark  # noqa: E402
from transforms import (  # noqa: E402
    RuleConfig, flag_rows, rules_report, split_valid_rejected,
)

log = logging.getLogger("datapulse.silver")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--date", required=True)
    ap.add_argument("--report-json", help="écrit aussi le rapport des règles dans ce fichier local")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO)

    month_start, next_month = month_bounds(a.date)
    spark = get_spark(f"bronze_to_silver_{month_start}")

    bronze = spark.table("g2_bronze.yellow_trips_raw").filter(F.col("_ingest_date") == F.lit(month_start))
    zone_ids = [r[0] for r in spark.table("g2_bronze.taxi_zones_raw").select("location_id").distinct().collect()]
    if not zone_ids:
        raise SystemExit("g2_bronze.taxi_zones_raw est vide : charger les zones d'abord")

    flagged = flag_rows(bronze, month_start, zone_ids, RuleConfig()).persist()
    valid, rejected = split_valid_rejected(flagged)
    report = rules_report(flagged)
    total = report[0]["total_brut"]
    n_valid, n_rej = report[-1]["conserves_apres"], total - report[-1]["conserves_apres"]
    log.info("bronze=%d  silver=%d  quarantaine=%d", total, n_valid, n_rej)
    if total == 0:
        raise SystemExit(f"aucune ligne bronze pour {month_start} : lancer bronze_load.py")

    # silver : partition days(pickup_ts) ; le filtre porte sur des bornes de jours
    # entiers, donc Iceberg remplace des partitions entières (pas de réécriture).
    lo, hi = F.lit(month_start).cast("timestamp"), F.lit(next_month).cast("timestamp")
    replace_where(spark, valid, "g2_silver.yellow_trips", (F.col("pickup_ts") >= lo) & (F.col("pickup_ts") < hi))
    replace_where(spark, rejected, "g2_silver.trip_quarantine", F.col("source_month") == F.lit(month_start))

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    rows = [(r["ordre"], r["motif_rejet"], r["rejetes"], r["conserves_apres"], r["pct_conserve"],
             r["total_brut"], month_start, now) for r in report]
    rep_df = spark.createDataFrame(rows, "ordre INT, motif_rejet STRING, rejetes LONG, conserves_apres LONG, "
                                         "pct_conserve DOUBLE, total_brut LONG, source_month DATE, calcule_le TIMESTAMP")
    replace_where(spark, rep_df, "g2_silver.regles_rapport", F.col("source_month") == F.lit(month_start))

    # Contrôle de conservation : rien ne disparaît entre les trois tables.
    s = spark.table("g2_silver.yellow_trips").filter((F.col("pickup_ts") >= lo) & (F.col("pickup_ts") < hi)).count()
    q = spark.table("g2_silver.trip_quarantine").filter(F.col("source_month") == F.lit(month_start)).count()
    if s + q != total:
        raise SystemExit(f"ERREUR conservation : bronze={total} != silver={s} + quarantaine={q}")
    for r in report:
        log.info("règle %2d %-30s rejetés=%-9d conservés=%-9d (%.2f %%)", r["ordre"], r["motif_rejet"],
                 r["rejetes"], r["conserves_apres"], r["pct_conserve"] or 0)
    if a.report_json:
        with open(a.report_json, "w") as fh:
            json.dump({"mois": str(month_start), "regles": report}, fh, indent=2, default=str)
    flagged.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
