"""silver -> gold (L2-4 à L2-6) : étoile, tables de référence, indicateurs batch.

    spark-submit spark/batch/silver_to_gold.py --date 2025-03-01 [--steps star,refs,aggs]

star  : dim_temps, dim_zone, dim_paiement (remplacées) + fait_course (mois de --date, idempotent)
refs  : ref_historique_demande, ref_duree_mediane_zone  (lues par le streaming de Gorgui)
aggs  : agg_profil_demande, agg_top_zones_mois, agg_vitesse_zone_heure (indicateurs 6, 7, 8)
Les refs et agg sont recalculées sur TOUT l'historique silver et remplacées en entier.
Le job échoue s'il reste une clé orpheline dans le fait.
"""
import argparse
import logging
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
from pyspark.sql import functions as F  # noqa: E402

from io_utils import month_bounds, replace_where  # noqa: E402
from session import get_spark  # noqa: E402
from transforms import (  # noqa: E402
    build_agg_profil_demande, build_agg_top_zones_mois, build_agg_vitesse_zone_heure,
    build_dim_paiement, build_dim_temps, build_dim_zone, build_fait_course,
    build_ref_duree_mediane_zone, build_ref_historique_demande, count_orphans,
)

log = logging.getLogger("datapulse.gold")


def history_range(spark):
    """Premier jour du premier mois -> dernier jour du dernier mois chargés."""
    r = spark.table("g2_gold.fait_course").agg(F.min("source_month"), F.max("source_month")).first()
    start, last_month = r[0], r[1]
    _, nxt = month_bounds(last_month.isoformat())
    from datetime import timedelta
    return start, nxt - timedelta(days=1)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--date", required=True)
    ap.add_argument("--steps", default="star,refs,aggs")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO)
    steps = set(a.steps.split(","))
    month_start, next_month = month_bounds(a.date)
    spark = get_spark(f"silver_to_gold_{month_start}")

    if "star" in steps:
        silver_month = spark.table("g2_silver.yellow_trips").filter(F.col("source_month") == F.lit(month_start))
        if silver_month.limit(1).count() == 0:
            raise SystemExit(f"silver vide pour {month_start} : lancer bronze_to_silver.py")
        dim_zone = build_dim_zone(spark.table("g2_bronze.taxi_zones_raw"))
        replace_where(spark, dim_zone, "g2_gold.dim_zone")
        replace_where(spark, build_dim_paiement(spark), "g2_gold.dim_paiement")

        lo, hi = F.lit(month_start).cast("timestamp"), F.lit(next_month).cast("timestamp")
        fait = build_fait_course(silver_month)
        replace_where(spark, fait, "g2_gold.fait_course", (F.col("pickup_ts") >= lo) & (F.col("pickup_ts") < hi))

        start, end = history_range(spark)
        dim_temps = build_dim_temps(spark, start, end)
        replace_where(spark, dim_temps, "g2_gold.dim_temps")

        orphans = count_orphans(spark.table("g2_gold.fait_course"), spark.table("g2_gold.dim_temps"),
                                spark.table("g2_gold.dim_zone"), spark.table("g2_gold.dim_paiement"))
        log.info("clés orphelines : %s", orphans)
        if any(orphans.values()):
            raise SystemExit(f"ERREUR : clés orphelines dans g2_gold.fait_course : {orphans}")

    if steps & {"refs", "aggs"}:
        fait = spark.table("g2_gold.fait_course")
        dim_zone = spark.table("g2_gold.dim_zone")
        start, end = history_range(spark)
        ref_hist = build_ref_historique_demande(spark, fait, dim_zone, start, end).persist()
        if "refs" in steps:
            replace_where(spark, ref_hist, "g2_gold.ref_historique_demande")
            replace_where(spark, build_ref_duree_mediane_zone(fait), "g2_gold.ref_duree_mediane_zone")
        if "aggs" in steps:
            replace_where(spark, build_agg_profil_demande(ref_hist), "g2_gold.agg_profil_demande")
            replace_where(spark, build_agg_top_zones_mois(fait, dim_zone), "g2_gold.agg_top_zones_mois")
            replace_where(spark, build_agg_vitesse_zone_heure(fait), "g2_gold.agg_vitesse_zone_heure")
        ref_hist.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
