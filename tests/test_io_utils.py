"""Dates de partition (décision D2) et alignement sur le schéma d'une table."""
from datetime import date

import pytest
from io_utils import align_to_table, month_bounds


@pytest.mark.parametrize("ds, debut, fin", [
    ("2025-03-17", date(2025, 3, 1), date(2025, 4, 1)),
    ("2025-03-01", date(2025, 3, 1), date(2025, 4, 1)),
    ("2025-12-31", date(2025, 12, 1), date(2026, 1, 1)),  # passage d'année
    ("2025-01-31", date(2025, 1, 1), date(2025, 2, 1)),
])
def test_month_bounds(ds, debut, fin):
    assert month_bounds(ds) == (debut, fin)


def test_alignement_apres_evolution_de_schema(spark):
    # La table cible a gagné une colonne (ALTER TABLE ADD COLUMN) que le DataFrame n'a pas,
    # et le DataFrame a une colonne que la table n'a pas : le job ne doit pas casser.
    spark.createDataFrame([], "a INT, b STRING, nouvelle DOUBLE").createOrReplaceTempView("cible_test")
    df = spark.createDataFrame([(1, "x", "en trop")], "a INT, b STRING, inconnue STRING")
    out = align_to_table(spark, df, "cible_test")
    assert out.columns == ["a", "b", "nouvelle"]
    r = out.collect()[0]
    assert (r["a"], r["b"], r["nouvelle"]) == (1, "x", None)
