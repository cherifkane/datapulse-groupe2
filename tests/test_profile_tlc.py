"""Test de profile_tlc.py sur un mois synthétique dont les anomalies sont connues."""
import sys
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))
import profile_tlc as p  # noqa: E402


def make_raw(tmp_path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "taxi_zone_lookup.csv").write_text(
        "LocationID,Borough,Zone,service_zone\n" + "".join(f"{i},B,Z{i},S\n" for i in range(1, 266)),
        encoding="utf-8")
    d = datetime
    rows = [
        # normale
        (1, d(2025, 1, 5, 10, 0), d(2025, 1, 5, 10, 20), 1, 2, 12.0, 15.0, 3.0),
        # durée négative
        (1, d(2025, 1, 5, 11, 0), d(2025, 1, 5, 10, 50), 1, 2, 12.0, 15.0, 3.0),
        # durée nulle
        (2, d(2025, 1, 6, 9, 0), d(2025, 1, 6, 9, 0), 3, 4, 5.0, 6.0, 1.0),
        # hors du mois
        (1, d(2024, 12, 31, 23, 0), d(2025, 1, 1, 0, 10), 5, 6, 8.0, 9.0, 2.0),
        # montant négatif + zone 264
        (1, d(2025, 1, 7, 8, 0), d(2025, 1, 7, 8, 30), 264, 2, -5.0, -6.0, 1.0),
        # zone inconnue (999)
        (1, d(2025, 1, 8, 8, 0), d(2025, 1, 8, 8, 30), 999, 2, 7.0, 8.0, 1.0),
        # doublon exact de la ligne normale
        (1, d(2025, 1, 5, 10, 0), d(2025, 1, 5, 10, 20), 1, 2, 12.0, 15.0, 3.0),
    ]
    cols = list(zip(*rows))
    names = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID",
             "DOLocationID", "fare_amount", "total_amount", "trip_distance"]
    pq.write_table(pa.table(dict(zip(names, cols))), raw / "yellow_tripdata_2025-01.parquet")
    return raw


def test_comptage_des_anomalies(tmp_path):
    raw = make_raw(tmp_path)
    zones = p.load_zone_ids(raw / "taxi_zone_lookup.csv")
    r = p.profile_month(raw / "yellow_tripdata_2025-01.parquet", 2025, 1, zones)
    a = r["anomalies"]
    assert r["rows"] == 7
    assert a["durée négative (dépose avant prise en charge)"] == 1
    assert a["durée nulle"] == 1
    assert a["prise en charge hors du mois du fichier"] == 1
    assert a["montant total négatif"] == 1
    assert a["zone de départ absente de la table des zones"] == 1
    assert a["zone de départ 264 ou 265 (Unknown / N/A)"] == 1
    assert a["doublons exacts (sur 6 colonnes clés)"] == 1


def test_rapport_markdown_genere(tmp_path):
    raw = make_raw(tmp_path)
    out = tmp_path / "docs" / "data_profile.md"
    assert p.main(["--raw", str(raw), "--out", str(out)]) == 0
    text = out.read_text(encoding="utf-8")
    for titre in ("## 1. Volumes", "## 2. Schéma", "## 3. Valeurs manquantes", "## 4. Anomalies", "## 5. Règles silver"):
        assert titre in text
    assert "| 2025-01 | 7 |" in text


def test_erreur_sans_fichier_de_zones(tmp_path):
    assert p.main(["--raw", str(tmp_path), "--out", str(tmp_path / "x.md")]) == 1
