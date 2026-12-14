"""Règles bronze -> silver et quarantaine (Étape 4.1 / 4.2)."""
from datetime import datetime

import pytest
from conftest import ALL_ZONES, MONTH
from transforms import RULE_ORDER, flag_rows, rules_report, split_valid_rejected

P = datetime(2025, 3, 5, 8, 10, 0)


def _motifs(df):
    return {r["trip_key"]: r["motif_rejet"] for r in df.collect()}


def _one(make_bronze, **override):
    flagged = flag_rows(make_bronze([override]), MONTH, ALL_ZONES)
    return flagged.collect()[0]["motif_rejet"]


def test_course_valide_est_conservee(make_bronze):
    assert _one(make_bronze) is None


@pytest.mark.parametrize(
    "override, motif",
    [
        ({"tpep_dropoff_datetime": None}, "horodatage_manquant"),
        ({"tpep_dropoff_datetime": P}, "duree_nulle_ou_negative"),
        ({"tpep_dropoff_datetime": datetime(2025, 3, 5, 8, 0, 0)}, "duree_nulle_ou_negative"),
        ({"tpep_dropoff_datetime": datetime(2025, 3, 5, 8, 10, 30)}, "duree_trop_courte"),
        ({"tpep_dropoff_datetime": datetime(2025, 3, 5, 16, 11, 0)}, "duree_trop_longue"),
        (
            {"tpep_pickup_datetime": datetime(2025, 2, 28, 23, 50, 0),
             "tpep_dropoff_datetime": datetime(2025, 3, 1, 0, 10, 0)},
            "date_hors_mois",
        ),
        ({"pulocationid": 999}, "zone_depart_inconnue"),
        ({"pulocationid": None}, "zone_depart_inconnue"),
        ({"dolocationid": 999}, "zone_arrivee_inconnue"),
        ({"pulocationid": 264}, "zone_depart_hors_nyc"),
        ({"total_amount": -5.0}, "montant_manquant_ou_negatif"),
        ({"fare_amount": None}, "montant_manquant_ou_negatif"),
        ({"trip_distance": -1.0}, "distance_invalide"),
        ({"trip_distance": 500.0}, "distance_invalide"),
        ({"trip_distance": 60.0}, "vitesse_aberrante"),  # 60 mi en 15 min = 240 mph
    ],
)
def test_chaque_regle_donne_son_motif(make_bronze, override, motif):
    assert _one(make_bronze, **override) == motif


def test_la_premiere_regle_violee_gagne(make_bronze):
    # Durée négative ET montant négatif : le motif est celui de la règle n°2.
    motif = _one(make_bronze, tpep_dropoff_datetime=datetime(2025, 3, 5, 8, 0, 0), total_amount=-1.0)
    assert motif == "duree_nulle_ou_negative"
    assert RULE_ORDER.index("duree_nulle_ou_negative") < RULE_ORDER.index("montant_manquant_ou_negatif")


def test_doublon_un_seul_exemplaire_conserve(make_bronze):
    flagged = flag_rows(make_bronze([{}, {}, {}]), MONTH, ALL_ZONES)
    motifs = sorted(str(r["motif_rejet"]) for r in flagged.collect())
    assert motifs == ["None", "doublon", "doublon"]


def test_un_doublon_ne_rejette_pas_l_original_invalide_a_tort(make_bronze):
    # Deux copies d'une course INVALIDE : elles gardent le motif de la règle,
    # pas « doublon » (le dédoublonnage ne concerne que les lignes valides).
    flagged = flag_rows(make_bronze([{"total_amount": -1.0}] * 2), MONTH, ALL_ZONES)
    assert {r["motif_rejet"] for r in flagged.collect()} == {"montant_manquant_ou_negatif"}


def test_aucune_ligne_perdue_entre_silver_et_quarantaine(make_bronze):
    rows = [{}, {"total_amount": -1.0}, {"pulocationid": 999}, {}, {"trip_distance": -2.0}]
    flagged = flag_rows(make_bronze(rows), MONTH, ALL_ZONES)
    valid, rejected = split_valid_rejected(flagged)
    assert valid.count() + rejected.count() == len(rows)
    assert "motif_rejet" in rejected.columns and "motif_rejet" not in valid.columns


def test_valeurs_manquantes_imputees(make_bronze):
    flagged = flag_rows(
        make_bronze([{"tip_amount": None, "airport_fee": None, "ratecodeid": None,
                      "payment_type": None, "store_and_fwd_flag": None, "passenger_count": None}]),
        MONTH, ALL_ZONES,
    )
    r = split_valid_rejected(flagged)[0].collect()[0]
    assert (r["tip_amount"], r["airport_fee"], r["ratecode_id"]) == (0.0, 0.0, 99)
    assert (r["payment_type"], r["store_and_fwd_flag"]) == (5, "N")
    assert r["passenger_count"] is None  # on n'invente pas de passagers


def test_rapport_des_regles_cumule(make_bronze):
    rows = [{}] * 2 + [{"total_amount": -1.0}] + [{"pulocationid": 999}]
    rep = rules_report(flag_rows(make_bronze(rows), MONTH, ALL_ZONES))
    by = {r["motif_rejet"]: r for r in rep}
    assert by["zone_depart_inconnue"]["rejetes"] == 1
    assert by["montant_manquant_ou_negatif"]["rejetes"] == 1
    assert by["doublon"]["rejetes"] == 1
    assert rep[-1]["conserves_apres"] == 1 and rep[-1]["total_brut"] == 4
    assert [r["ordre"] for r in rep] == list(range(1, len(RULE_ORDER) + 1))
