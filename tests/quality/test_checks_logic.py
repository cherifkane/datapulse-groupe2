"""Tests de la logique des contrôles qualité (sans Spark)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "spark" / "quality"))
import checks as c  # noqa: E402


def test_month_start():
    assert c.month_start("2025-03-17") == "2025-03-01"
    assert c.month_start("2025-12-01") == "2025-12-01"


def test_les_trois_familles_exigees_par_le_sujet_sont_couvertes():
    kinds = {x.kind for x in c.build_checks("2025-03-01")}
    assert {"unicité", "non-nuls", "fraîcheur"} <= kinds
    assert len(c.build_checks("2025-03-01")) >= 3


def test_les_requetes_ciblent_le_bon_mois_et_les_bonnes_tables():
    sqls = [x.sql for x in c.build_checks("2025-03-17")]
    assert all("2025-03-01" in s for s in sqls)
    assert any("g2_silver.yellow_trips" in s for s in sqls)
    assert any("g2_gold.fait_course" in s for s in sqls)
    assert all(" AS n" in s for s in sqls)


def test_tout_reussit_code_zero():
    results = c.run_checks(c.build_checks("2025-03-01"), lambda sql: 0)
    code, text = c.summarize(results)
    assert code == 0 and "8/8 contrôles réussis" in text


def test_un_echec_donne_code_un_mais_tous_les_controles_sont_executes():
    seen = []

    def run_sql(sql):
        seen.append(sql)
        return 5 if "COUNT(DISTINCT trip_key)" in sql and "silver" in sql else 0

    checks = c.build_checks("2025-03-01")
    results = c.run_checks(checks, run_sql)
    code, text = c.summarize(results)
    assert code == 1
    assert len(seen) == len(checks)               # aucun contrôle sauté après le premier échec
    assert sum(not r.ok for r in results) == 1
    assert "ÉCHEC" in text and "7/8" in text


def test_une_erreur_sql_compte_comme_un_echec():
    def run_sql(sql):
        raise RuntimeError("table introuvable")

    results = c.run_checks(c.build_checks("2025-03-01"), run_sql)
    assert all(not r.ok for r in results)
    assert "table introuvable" in results[0].error
    assert c.summarize(results)[0] == 1


def test_seuil_tolere():
    chk = c.Check("x", "unicité", "d", "SELECT 3 AS n", max_bad=3)
    assert c.run_checks([chk], lambda sql: 3)[0].ok
    assert not c.run_checks([chk], lambda sql: 4)[0].ok
