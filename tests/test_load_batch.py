"""Tests du chargement gold -> Cassandra (sans Spark ni Cassandra)."""
import sys
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "serving"))
import load_batch as lb  # noqa: E402

NOW = datetime(2026, 12, 18, 10, 0, 0)


def test_heatmap_convertit_les_types_et_ignore_les_lignes_sans_cle():
    rows = [{"jour_semaine": 3, "heure": 8, "moyenne_courses": 123.5},
            {"jour_semaine": None, "heure": 1, "moyenne_courses": 1.0}]
    assert lb.heatmap_params(rows, NOW) == [(3, 8, 123.5, NOW)]


def test_top_zones_garde_le_mois_en_texte_et_nomme_les_zones_inconnues():
    rows = [{"mois": "2025-03", "rang": 1, "zone_id": 132, "zone": "JFK Airport", "nb_courses": 99000},
            {"mois": "2025-03", "rang": 2, "zone_id": 999, "zone": None, "nb_courses": 5}]
    out = lb.top_params(rows, NOW)
    assert out[0][:5] == ("2025-03", 1, 132, "JFK Airport", 99000)
    assert out[1][3] == "zone 999"


def test_vitesse_ignore_les_valeurs_nulles():
    rows = [{"zone_id": 161, "heure": 18, "vitesse_moyenne_mph": 7.25},
            {"zone_id": 162, "heure": 3, "vitesse_moyenne_mph": None}]
    assert lb.speed_params(rows, NOW) == [(161, 18, 7.25, NOW)]


class FakeSession:
    def __init__(self):
        self.prepared, self.executed = [], []

    def prepare(self, cql):
        self.prepared.append(cql)
        return cql

    def execute(self, stmt, params):
        self.executed.append((stmt, params))


def ok_executor(session, prepared, params, **kw):
    return [(True, None) for _ in params]


def test_write_plan_ecrit_les_trois_tables_dans_l_ordre():
    plan = lb.build_plan([{"jour_semaine": 1, "heure": 0, "moyenne_courses": 1.0}],
                         [{"mois": "2025-01", "rang": 1, "zone_id": 1, "zone": "A", "nb_courses": 2}],
                         [{"zone_id": 1, "heure": 0, "vitesse_moyenne_mph": 9.0}], NOW)
    s = FakeSession()
    assert lb.write_plan(s, plan, ok_executor) == {"demand_heatmap": 1, "top_zones_month": 1,
                                                    "speed_zone_hour": 1}
    assert [c.split()[2] for c in s.prepared] == ["demand_heatmap", "top_zones_month", "speed_zone_hour"]


def test_write_plan_refuse_un_chargement_vide():
    plan = lb.build_plan([], [], [], NOW)
    with pytest.raises(RuntimeError, match="aucune ligne"):
        lb.write_plan(FakeSession(), plan, ok_executor)


def test_write_plan_signale_une_ecriture_en_echec():
    plan = lb.build_plan([{"jour_semaine": 1, "heure": 0, "moyenne_courses": 1.0}], [], [], NOW)
    bad = lambda s, p, params, **kw: [(False, Exception("timeout"))]  # noqa: E731
    with pytest.raises(RuntimeError, match="1 écritures en échec"):
        lb.write_plan(FakeSession(), plan, bad)


def test_heartbeat_ecrit_le_job_load_batch():
    s = FakeSession()
    lb.write_heartbeat(s, 42, NOW)
    assert s.executed[0][1] == ("load_batch", NOW, None, 42)
