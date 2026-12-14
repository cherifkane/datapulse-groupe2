"""Étoile, tables de référence et indicateurs batch (Étape 3.2, 4.1, 5.3)."""
from datetime import date, datetime

import pytest
from conftest import ALL_ZONES, MONTH
from pyspark.sql import functions as F
from transforms import (
    build_agg_profil_demande, build_agg_top_zones_mois, build_agg_vitesse_zone_heure,
    build_dim_paiement, build_dim_temps, build_dim_zone, build_fait_course,
    build_ref_duree_mediane_zone, build_ref_historique_demande, count_orphans,
    flag_rows, iso_dow, split_valid_rejected, time_key,
)


@pytest.fixture
def zones(spark):
    rows = [(i, "Manhattan" if i < 200 else "N/A", f"Zone {i}", "Yellow Zone") for i in ALL_ZONES]
    return spark.createDataFrame(rows, "location_id INT, borough STRING, zone STRING, service_zone STRING")


def _silver(make_bronze, rows):
    return split_valid_rejected(flag_rows(make_bronze(rows), MONTH, ALL_ZONES))[0]


def test_iso_dow_lundi_1_dimanche_7(spark):
    # 2025-03-03 est un lundi, 2025-03-09 un dimanche.
    r = spark.createDataFrame([(date(2025, 3, 3),), (date(2025, 3, 9),)], "d DATE").select(iso_dow("d").alias("x")).collect()
    assert [x["x"] for x in r] == [1, 7]


def test_cle_de_temps(spark):
    r = spark.createDataFrame([(datetime(2025, 3, 5, 8, 10),)], "t TIMESTAMP").select(time_key("t").alias("k")).collect()
    assert r[0]["k"] == 2025030508


def test_dim_temps_calendrier_complet(spark):
    d = build_dim_temps(spark, date(2025, 3, 1), date(2025, 3, 31))
    assert d.count() == 31 * 24 and d.select("id_temps").distinct().count() == 31 * 24
    row = d.filter(F.col("id_temps") == 2025030508).collect()[0]
    assert (row["jour_semaine"], row["nom_jour_semaine"], row["est_weekend"]) == (3, "mercredi", False)
    assert d.filter(F.col("date") == date(2025, 3, 8)).first()["est_weekend"] is True  # samedi


def test_dim_zone_nettoie_les_na(zones):
    dz = build_dim_zone(zones).filter(F.col("id_zone") == 250).collect()[0]
    assert dz["arrondissement"] == "Inconnu"


def test_etoile_sans_cle_orpheline(spark, make_bronze, zones):
    silver = _silver(make_bronze, [{}, {"pulocationid": 132, "dolocationid": 264, "payment_type": 2},
                                   {"payment_type": 9}])  # 9 -> ramené à 5 (inconnu)
    fait = build_fait_course(silver)
    orphans = count_orphans(
        fait, build_dim_temps(spark, date(2025, 3, 1), date(2025, 3, 31)),
        build_dim_zone(zones), build_dim_paiement(spark),
    )
    assert fait.count() == 3 and orphans == {k: 0 for k in orphans}


def test_orphelin_detecte_si_la_dimension_est_incomplete(spark, make_bronze, zones):
    fait = build_fait_course(_silver(make_bronze, [{}]))
    court = build_dim_temps(spark, date(2025, 3, 10), date(2025, 3, 31))  # n'inclut pas le 5 mars
    orphans = count_orphans(fait, court, build_dim_zone(zones), build_dim_paiement(spark))
    assert orphans["id_temps_depart"] == 1  # le contrôle fonctionne vraiment


def test_mesures_du_fait(make_bronze):
    f = build_fait_course(_silver(make_bronze, [{}])).collect()[0]
    assert f["duree_s"] == 900 and f["vitesse_mph"] == pytest.approx(10.0)
    assert f["pourboire_pct"] == pytest.approx(3.0 / 14.0)


def test_moyenne_historique_compte_les_jours_sans_course(spark, make_bronze, zones):
    # 1 course dans la zone 161, le lundi 3 mars 2025 à 08 h.
    # Sur le mois de mars 2025 il y a 5 lundis (3, 10, 17, 24, 31) : moyenne = 1/5.
    fait = build_fait_course(_silver(make_bronze, [{
        "tpep_pickup_datetime": datetime(2025, 3, 3, 8, 5), "tpep_dropoff_datetime": datetime(2025, 3, 3, 8, 20)}]))
    ref = build_ref_historique_demande(spark, fait, build_dim_zone(zones), date(2025, 3, 1), date(2025, 3, 31))
    r = ref.filter((F.col("pu_location_id") == 161) & (F.col("jour_semaine") == 1) & (F.col("heure") == 8)).collect()[0]
    assert r["nb_jours"] == 5 and r["moyenne_courses"] == pytest.approx(0.2)
    # Une zone sans aucune course existe quand même, à 0 (et non absente).
    calme = ref.filter((F.col("pu_location_id") == 7) & (F.col("jour_semaine") == 1) & (F.col("heure") == 8)).collect()[0]
    assert calme["moyenne_courses"] == 0.0
    # Les zones 264/265 ne sont pas des zones de départ.
    assert ref.filter(F.col("pu_location_id").isin(264, 265)).count() == 0
    assert ref.count() == 263 * 7 * 24


def test_mediane_des_durees(make_bronze):
    d = lambda m: {"tpep_dropoff_datetime": datetime(2025, 3, 5, 8, 10 + m)}  # noqa: E731
    fait = build_fait_course(_silver(make_bronze, [d(5), d(10), d(30)]))  # 300, 600, 1800 s
    r = build_ref_duree_mediane_zone(fait).collect()[0]
    assert r["mediane_duree_s"] == 600.0 and r["nb_courses"] == 3


def test_profil_de_demande_ajoute_le_reseau(spark, make_bronze, zones):
    fait = build_fait_course(_silver(make_bronze, [{}]))
    ref = build_ref_historique_demande(spark, fait, build_dim_zone(zones), date(2025, 3, 1), date(2025, 3, 31))
    prof = build_agg_profil_demande(ref)
    assert prof.filter(F.col("zone_id") == 0).count() == 7 * 24
    mercredi_8h = prof.filter((F.col("zone_id") == 0) & (F.col("jour_semaine") == 3) & (F.col("heure") == 8)).collect()[0]
    assert mercredi_8h["total_courses"] == 1


def test_top_zones_par_mois(spark, make_bronze, zones):
    rows = [{"pulocationid": 10}] * 1 + [{"pulocationid": 20, "vendorid": v} for v in (1, 2)]
    fait = build_fait_course(_silver(make_bronze, rows))
    top = build_agg_top_zones_mois(fait, build_dim_zone(zones), top_n=10).orderBy("rang").collect()
    assert [(r["rang"], r["zone_id"], r["nb_courses"]) for r in top] == [(1, 20, 2), (2, 10, 1)]


def test_vitesse_ponderee_et_non_moyenne_des_vitesses(make_bronze):
    # Course A : 1 mi en 360 s -> 10 mph ; course B : 9 mi en 1080 s -> 30 mph.
    # Pondérée : 10 mi / 0,4 h = 25 mph (la moyenne des vitesses donnerait 20).
    a = {"trip_distance": 1.0, "tpep_dropoff_datetime": datetime(2025, 3, 5, 8, 16), "total_amount": 5.0, "fare_amount": 4.0}
    b = {"trip_distance": 9.0, "tpep_dropoff_datetime": datetime(2025, 3, 5, 8, 28), "vendorid": 2}
    r = build_agg_vitesse_zone_heure(build_fait_course(_silver(make_bronze, [a, b]))).collect()[0]
    assert r["heure"] == 8 and r["nb_courses"] == 2
    assert r["vitesse_moyenne_mph"] == pytest.approx(25.0)
