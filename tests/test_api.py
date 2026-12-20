"""Tests de l'API REST (bonus) avec une fausse session Cassandra."""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")
from fastapi.testclient import TestClient  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "api"))
import main  # noqa: E402


class FakeSession:
    def __init__(self, tables):
        self.tables = tables

    def execute(self, cql, params=()):
        for key, rows in self.tables.items():
            if key in cql:
                return rows
        return []


def client(tables, fail=False):
    def getter():
        if fail:
            raise ConnectionError("down")
        return FakeSession(tables)
    main.get_session = getter                      # les routes appellent get_session() à chaque requête
    return TestClient(main.app)


NOW = datetime.now(timezone.utc).replace(tzinfo=None)


def test_health_ok_quand_le_streaming_est_frais():
    c = client({"pipeline_heartbeat": [NS(written_at=NOW - timedelta(seconds=20))]})
    r = c.get("/health")
    assert r.status_code == 200 and r.json()["streaming"] == "ok"


def test_health_503_quand_cassandra_est_arretee():
    assert client({}, fail=True).get("/health").status_code == 503


def test_health_signale_un_streaming_perime():
    c = client({"pipeline_heartbeat": [NS(written_at=NOW - timedelta(hours=1))]})
    assert c.get("/health").json()["streaming"] == "périmé"


def test_demand_zones_tri_decroissant_et_limite():
    rows = [NS(zone_id=1, window_end=NOW, trips_60m=5, hist_ref=4.0, deviation_pct=25.0, written_at=NOW),
            NS(zone_id=2, window_end=NOW, trips_60m=50, hist_ref=40.0, deviation_pct=25.0, written_at=NOW)]
    out = client({"demand_zone_current": rows}).get("/indicators/demand-zones?limit=1").json()
    assert [z["zone_id"] for z in out] == [2]


def test_top_zones_404_si_mois_inconnu_et_422_si_format_invalide():
    c = client({})
    assert c.get("/indicators/top-zones?month=2024-01").status_code == 404
    assert c.get("/indicators/top-zones?month=janvier").status_code == 422
