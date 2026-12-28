"""Tests Spark (session locale) de la logique du flux : parsing, nettoyage, écarts, référence."""
import json

import pytest

from streaming_fixtures import spark_streaming  # noqa: F401
import contract as C
import stream_common as S
from pyspark.sql import functions as F


def ev(**kw):
    base = {"trip_id": "t-1-0", "event_type": "prise_en_charge", "event_time": "2025-07-01T10:02:00",
            "pu_location_id": 10, "ingest_ts": "2026-12-12T10:00:00.123+00:00", "replay_loop": 0}
    base.update(kw)
    return base


def depose(**kw):
    return ev(**{"event_type": "depose", "do_location_id": 20, "duration_s": 600, "distance_mi": 2.5,
                 "total_amount": 14.0, **kw})


def raw_df(spark, events):
    """Messages bruts comme les livre Kafka : une colonne ``value`` (texte JSON)."""
    rows = [(e if isinstance(e, str) else json.dumps(e),) for e in events]
    return spark.createDataFrame(rows, "value string")


# --------------------------------------------------------------------------- #
# Parsing
# --------------------------------------------------------------------------- #
def test_parse_keeps_local_time_and_reads_utc_ingest_ts(spark_streaming):
    df = S.parse_events(raw_df(spark_streaming, [ev()]))
    r = df.select(F.date_format("event_time", "yyyy-MM-dd HH:mm:ss").alias("et"),
                  F.date_format("ingest_ts", "yyyy-MM-dd HH:mm:ss.SSS").alias("it"), "pu_location_id").first()
    assert r["et"] == "2025-07-01 10:02:00"             # heure locale NYC conservée telle quelle (jamais convertie)
    assert r["it"] == "2026-12-12 10:00:00.123"          # +00:00 -> instant UTC (session en UTC)
    assert r["pu_location_id"] == 10
    assert df.schema["event_time"].dataType.simpleString() == "timestamp"


def motifs(spark, events):
    df = S.with_motif_rejet(S.parse_events(raw_df(spark, events)))
    return [r["motif_rejet"] for r in df.collect()]


def test_cleaning_rules_give_the_expected_reject_reason(spark_streaming):
    cases = [
        (ev(), None),
        (depose(), None),
        ("{ceci n'est pas du json", "json_invalide_ou_champ_manquant"),
        (ev(event_time="hier soir"), "json_invalide_ou_champ_manquant"),
        (ev(event_type="annulation"), "type_evenement_inconnu"),
        (ev(pu_location_id=264), "zone_depart_invalide"),         # 264 = Unknown dans la table des zones
        (ev(pu_location_id=0), "zone_depart_invalide"),
        (depose(do_location_id=265), "zone_arrivee_invalide"),
        (depose(duration_s=C.MIN_DURATION_S - 1), "duree_aberrante"),
        (depose(duration_s=C.MAX_DURATION_S + 1), "duree_aberrante"),
        (depose(duration_s=None), "duree_aberrante"),
        (depose(distance_mi=-1.0), "distance_aberrante"),
        (depose(distance_mi=C.MAX_DISTANCE_MI + 1), "distance_aberrante"),
        (depose(total_amount=-5.0), "montant_negatif"),
        (depose(duration_s=C.MIN_DURATION_S), None),              # bornes incluses
        (depose(duration_s=C.MAX_DURATION_S), None),
    ]
    got = motifs(spark_streaming, [c for c, _ in cases])
    assert got == [m for _, m in cases]


def test_prise_en_charge_is_not_judged_on_dropoff_fields(spark_streaming):
    # une prise en charge n'a ni durée ni montant : elle ne doit pas être rejetée pour ça
    assert motifs(spark_streaming, [ev(duration_s=1, total_amount=-1)]) == [None]


def test_valid_events_keep_only_contract_columns(spark_streaming):
    df = S.valid_events(S.parse_events(raw_df(spark_streaming, [ev(), ev(pu_location_id=999)])))
    assert df.columns == S.EVENT_COLUMNS and df.count() == 1


# --------------------------------------------------------------------------- #
# Écarts et jour de semaine
# --------------------------------------------------------------------------- #
def test_ecart_pct(spark_streaming):
    df = spark_streaming.createDataFrame([(120.0, 100.0), (50.0, 100.0), (5.0, 0.0), (5.0, None), (None, 10.0)],
                                         "v double, r double")
    out = [r["e"] for r in df.select(S.ecart_pct(F.col("v"), F.col("r")).alias("e")).collect()]
    assert out == [20.0, -50.0, None, None, None]               # référence nulle ou absente -> pas d'écart


def test_jour_iso_is_monday_1_to_sunday_7(spark_streaming):
    dates = ["2025-07-01", "2025-07-05", "2025-07-06", "2025-07-07"]     # mardi, samedi, dimanche, lundi
    df = spark_streaming.createDataFrame([(d,) for d in dates], "d string").select(
        S.jour_iso(F.col("d").cast("timestamp")).alias("j"))
    assert [r["j"] for r in df.collect()] == [2, 6, 7, 1]


# --------------------------------------------------------------------------- #
# Référence historique (indicateurs 4 et 5)
# --------------------------------------------------------------------------- #
def ref_demande(spark):
    rc = C.REF_DEMANDE_COLS
    # zone 1, mardi (ISO 2) : 13 h -> 100 courses/heure, 14 h -> 200 ; mercredi (3) 0 h -> 60 ; mardi 23 h -> 30
    rows = [(1, 2, 13, 100.0), (1, 2, 14, 200.0), (1, 2, 23, 30.0), (1, 3, 0, 60.0), (2, 2, 14, 0.0)]
    return spark.createDataFrame(rows, f"{rc['zone']} int, {rc['jour']} int, {rc['heure']} int, {rc['moyenne']} double")


def windows(spark, rows):
    return spark.createDataFrame(rows, "zone_id int, debut string, fin string, nb_courses long").select(
        "zone_id", F.col("debut").cast("timestamp").alias("debut_fenetre"),
        F.col("fin").cast("timestamp").alias("fin_fenetre"), "nb_courses")


def test_demand_reference_is_weighted_by_hour_overlap(spark_streaming):
    w = windows(spark_streaming, [
        (1, "2025-07-01 13:35:00", "2025-07-01 14:35:00", 150),   # 25 min en 13 h, 35 min en 14 h
        (1, "2025-07-01 14:00:00", "2025-07-01 15:00:00", 300),   # pile dans l'heure 14 (poids 1)
        (1, "2025-07-01 23:30:00", "2025-07-02 00:30:00", 90),    # passe minuit : mardi 23 h puis mercredi 0 h
        (2, "2025-07-01 14:00:00", "2025-07-01 15:00:00", 10),    # référence = 0 -> pas d'écart
        (3, "2025-07-01 14:00:00", "2025-07-01 15:00:00", 10),    # zone absente de la référence
    ])
    out = {(r["zone_id"], str(r["debut_fenetre"])[:16]): r for r in
           S.add_demand_reference(w, ref_demande(spark_streaming)).collect()}
    r1 = out[(1, "2025-07-01 13:35")]
    expected = 100 * 25 / 60 + 200 * 35 / 60                                            # 158,33
    assert r1["valeur_reference"] == pytest.approx(expected)
    assert r1["ecart_pct"] == pytest.approx((150 - expected) / expected * 100)
    assert out[(1, "2025-07-01 14:00")]["valeur_reference"] == pytest.approx(200.0)
    assert out[(1, "2025-07-01 14:00")]["ecart_pct"] == pytest.approx(50.0)
    assert out[(1, "2025-07-01 23:30")]["valeur_reference"] == pytest.approx(0.5 * 30 + 0.5 * 60)
    assert out[(2, "2025-07-01 14:00")]["valeur_reference"] == 0.0 and out[(2, "2025-07-01 14:00")]["ecart_pct"] is None
    assert out[(3, "2025-07-01 14:00")]["valeur_reference"] is None and out[(3, "2025-07-01 14:00")]["ecart_pct"] is None
    assert len(out) == 5                                         # la jointure ne duplique ni ne perd de fenêtre


def test_duration_reference_needs_ten_courses(spark_streaming):
    rc = C.REF_DUREE_COLS
    ref = spark_streaming.createDataFrame([(1, 600.0), (2, 600.0)], f"{rc['zone']} int, {rc['mediane']} double")
    w = spark_streaming.createDataFrame(
        [(1, 9, 900.0), (1, 10, 900.0), (2, 25, 300.0), (3, 12, 800.0)],
        "zone_id int, nb_courses long, duree_moyenne_s double")
    out = {(r["zone_id"], r["nb_courses"]): r for r in S.add_duration_reference(w, ref).collect()}
    assert (1, 9) not in out                                     # < 10 courses : bruité, non affiché
    assert out[(1, 10)]["ecart_pct"] == pytest.approx(50.0)      # 900 vs médiane 600
    assert out[(2, 25)]["ecart_pct"] == pytest.approx(-50.0)
    assert out[(3, 12)]["ecart_pct"] is None                     # zone sans médiane


def test_indicator_rows_have_the_gold_schema(spark_streaming):
    w = windows(spark_streaming, [(1, "2025-07-01 14:00:00", "2025-07-01 15:00:00", 300)]) \
        .withColumn("ingest_ts_max", F.current_timestamp())
    rows = S.as_indicator_rows(w, C.IND_1, "nb_courses")
    assert rows.columns == S.INDICATOR_COLUMNS
    r = rows.first()
    assert (r["indicateur"], r["zone_id"], r["valeur"], r["valeur_reference"], r["ecart_pct"]) == ("1", 1, 300.0, None, None)
    net = S.as_indicator_rows(w.withColumn("valeur", F.lit(60.0)), C.IND_2, "valeur", zone=False).first()
    assert net["zone_id"] is None
