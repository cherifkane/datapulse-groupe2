"""Contrôles qualité automatiques du DAG quotidien (livrable D3-3).

    spark-submit spark/quality/checks.py --date 2025-03-01 [--max-age-hours 24] [--json out.json]

Pour le mois qui contient --date, vérifie les tables silver et gold :
  - unicité des clés (g2_silver.yellow_trips, g2_gold.fait_course)
  - absence de valeurs nulles sur les colonnes obligatoires
  - intégrité référentielle du schéma en étoile (zones de la dimension)
  - fraîcheur : le mois est présent et les tables ont été écrites récemment

Chaque contrôle est une requête SQL qui compte les lignes fautives (n) ; il réussit si n <= max_bad.
Tous les contrôles sont exécutés, puis le job échoue (code 1) si l'un d'eux échoue : la tâche
Airflow passe alors au rouge et bloque la suite du DAG.

La logique (construction et évaluation des contrôles) ne dépend pas de Spark : elle est testée par
tests/quality/test_checks_logic.py. Les requêtes SQL, elles, ne sont validées que sur le cluster.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import asdict, dataclass
from typing import Callable

SILVER = "g2_silver.yellow_trips"
GOLD_FACT = "g2_gold.fait_course"
SILVER_REQUIRED = ["trip_key", "pickup_ts", "dropoff_ts", "duration_s", "pu_location_id",
                   "do_location_id", "total_amount"]
GOLD_REQUIRED = ["trip_key", "id_temps_depart", "id_zone_depart", "id_zone_arrivee", "id_paiement",
                 "pickup_ts", "duree_s", "montant_total"]


@dataclass(frozen=True)
class Check:
    name: str
    kind: str          # unicité | non-nuls | intégrité | fraîcheur
    description: str
    sql: str           # une ligne, une colonne « n » : nombre de lignes fautives
    max_bad: int = 0


@dataclass
class Result:
    name: str
    kind: str
    bad: int | None
    max_bad: int
    ok: bool
    error: str = ""


def month_start(date_str: str) -> str:
    """'2025-03-17' -> '2025-03-01'."""
    year, month, _ = date_str.split("-")
    return f"{int(year):04d}-{int(month):02d}-01"


def build_checks(date_str: str, max_age_hours: int = 24) -> list[Check]:
    m = month_start(date_str)
    where = f"source_month = DATE '{m}'"

    def unique(table: str) -> Check:
        return Check(
            f"unicite_{table.replace('.', '_')}", "unicité",
            f"trip_key est unique dans {table} pour le mois {m}",
            f"SELECT COUNT(*) - COUNT(DISTINCT trip_key) AS n FROM {table} WHERE {where}")

    def not_null(table: str, cols: list[str]) -> Check:
        cond = " OR ".join(f"{c} IS NULL" for c in cols)
        return Check(
            f"non_nuls_{table.replace('.', '_')}", "non-nuls",
            f"aucune valeur nulle sur {', '.join(cols)} dans {table} pour le mois {m}",
            f"SELECT COUNT(*) AS n FROM {table} WHERE {where} AND ({cond})")

    def zone_exists(col: str, label: str) -> Check:
        return Check(
            f"integrite_zone_{label}", "intégrité",
            f"chaque {col} de {GOLD_FACT} existe dans g2_gold.dim_zone (mois {m})",
            f"SELECT COUNT(*) AS n FROM {GOLD_FACT} f LEFT JOIN g2_gold.dim_zone z ON f.{col} = z.id_zone "
            f"WHERE f.{where} AND z.id_zone IS NULL")

    def fresh(table: str) -> Check:
        return Check(
            f"fraicheur_{table.replace('.', '_')}", "fraîcheur",
            f"{table} contient des lignes pour {m} et a été écrite il y a moins de {max_age_hours} h",
            f"SELECT CASE WHEN (SELECT COUNT(*) FROM {table} WHERE {where}) > 0 "
            f"AND (SELECT MAX(committed_at) FROM {table}.snapshots) >= "
            f"current_timestamp() - INTERVAL {max_age_hours} HOURS THEN 0 ELSE 1 END AS n")

    return [
        unique(SILVER), unique(GOLD_FACT),
        not_null(SILVER, SILVER_REQUIRED), not_null(GOLD_FACT, GOLD_REQUIRED),
        zone_exists("id_zone_depart", "depart"), zone_exists("id_zone_arrivee", "arrivee"),
        fresh(SILVER), fresh(GOLD_FACT),
    ]


def run_checks(checks: list[Check], run_sql: Callable[[str], int]) -> list[Result]:
    """Exécute tous les contrôles, même si l'un échoue ; une erreur SQL compte comme un échec."""
    results = []
    for c in checks:
        try:
            bad = int(run_sql(c.sql))
            results.append(Result(c.name, c.kind, bad, c.max_bad, bad <= c.max_bad))
        except Exception as exc:  # noqa: BLE001 : un contrôle non exécuté ne doit jamais passer
            results.append(Result(c.name, c.kind, None, c.max_bad, False, f"{type(exc).__name__}: {exc}"))
    return results


def summarize(results: list[Result]) -> tuple[int, str]:
    lines = []
    for r in results:
        state = "OK     " if r.ok else "ÉCHEC  "
        detail = r.error if r.error else f"{r.bad} ligne(s) fautive(s) (maximum toléré : {r.max_bad})"
        lines.append(f"{state}{r.kind:<11} {r.name:<36} {detail}")
    failed = [r for r in results if not r.ok]
    lines.append(f"\n{len(results) - len(failed)}/{len(results)} contrôles réussis.")
    return (1 if failed else 0), "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--date", required=True, help="AAAA-MM-JJ ; le mois qui contient cette date est contrôlé")
    ap.add_argument("--max-age-hours", type=int, default=24)
    ap.add_argument("--json", help="écrit aussi le résultat dans ce fichier local")
    a = ap.parse_args(argv)

    sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "batch"))
    from session import get_spark  # noqa: PLC0415  (nécessite Spark : import tardif)

    spark = get_spark(f"quality_checks_{month_start(a.date)}")
    try:
        results = run_checks(build_checks(a.date, a.max_age_hours),
                             lambda sql: spark.sql(sql).collect()[0]["n"])
    finally:
        spark.stop()
    code, text = summarize(results)
    print(text)
    if a.json:
        with open(a.json, "w", encoding="utf-8") as fh:
            json.dump([asdict(r) for r in results], fh, indent=2, ensure_ascii=False)
    return code


if __name__ == "__main__":
    sys.exit(main())
