"""Tests de run_sql.py : compte rendu horodaté des captures (sans Iceberg ni cluster)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "spark" / "batch"))
import run_sql  # noqa: E402


def _run(spark, sql, variables=None, keep_going=True):
    lines = []
    failures = run_sql.run(spark, sql, variables or {}, keep_going, lines.append)
    return failures, "".join(lines)


def test_variable_remplacee_et_resultat_affiche(spark):
    spark.range(5).createOrReplaceTempView("t_run_sql")
    sql = "-- commentaire ignoré\nSELECT COUNT(*) AS n FROM t_run_sql WHERE id < <limite>;"
    failures, out = _run(spark, sql, {"limite": "3"})
    assert failures == 0
    assert "WHERE id < 3" in out and "| 3|" in out.replace(" ", "").replace("|3|", "| 3|")
    assert "UTC" in out and "--- OK" in out  # horodatage et durée


def test_parametre_manquant_ignore_sans_echec(spark):
    failures, out = _run(spark, "SELECT 1 FROM t VERSION AS OF <id>;")
    assert failures == 0 and "IGNORÉE" in out and "<id>" in out


def test_erreur_comptee_et_suite_executee_avec_keep_going(spark):
    sql = "SELECT * FROM table_inexistante_xyz;\nSELECT 987654 AS reponse;"
    failures, out = _run(spark, sql, keep_going=True)
    assert failures == 1
    assert "ERREUR" in out and "987654" in out


def test_arret_a_la_premiere_erreur_sans_keep_going(spark):
    sql = "SELECT * FROM table_inexistante_xyz;\nSELECT 987654 AS reponse;"
    failures, out = _run(spark, sql, keep_going=False)
    assert failures == 1 and "987654" not in out


def test_instruction_sans_resultat_ne_plante_pas(spark):
    failures, out = _run(spark, "CREATE TEMPORARY VIEW v_run_sql AS SELECT 1 AS x;")
    assert failures == 0 and "--- OK" in out
