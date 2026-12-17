"""Exécute un fichier .sql instruction par instruction et écrit un compte rendu horodaté.

Sert aux captures exigées par le plan (L3-2 démonstrations Iceberg, L3-5 requêtes de
vérification) : chaque instruction est affichée avec l'heure UTC, son résultat et sa durée.

    spark-submit spark/batch/run_sql.py --file sql/verify_queries.sql \
        --out docs/captures/l3-5_verification.txt
    spark-submit spark/batch/run_sql.py --file sql/iceberg_demos.sql --var id=123456789 \
        --out docs/captures/l3-2_iceberg.txt --keep-going

--var NOM=VALEUR remplace <NOM> dans le SQL (ex. <id> : identifiant d'instantané).
Une instruction qui contient encore un <paramètre> non fourni est ignorée et signalée.
Code de sortie 1 si une instruction a échoué (avec --keep-going, après avoir tout exécuté).
"""
import argparse
import os
import re
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(__file__))
from init_lakehouse import statements  # noqa: E402

PLACEHOLDER = re.compile(r"<[a-z_]+>")


def apply_vars(sql: str, variables: dict) -> str:
    for k, v in variables.items():
        sql = sql.replace(f"<{k}>", v)
    return sql


def run(spark, sql_text: str, variables: dict, keep_going: bool, write) -> int:
    """Exécute le texte SQL ; renvoie le nombre d'instructions en échec."""
    failures = 0
    for i, st in enumerate(statements(apply_vars(sql_text, variables)), 1):
        stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        write(f"\n=== [{i}] {stamp}\n{st};\n")
        if PLACEHOLDER.search(st):
            write(f"--- IGNORÉE : paramètre manquant {PLACEHOLDER.findall(st)} (utiliser --var)\n")
            continue
        t0 = time.time()
        try:
            df = spark.sql(st)
            if df.columns:
                write(df._jdf.showString(200, 0, False))
            write(f"--- OK en {time.time() - t0:.1f} s\n")
        except Exception as exc:  # noqa: BLE001 : on veut consigner n'importe quelle erreur Spark
            failures += 1
            write(f"--- ERREUR : {str(exc).splitlines()[0][:300]}\n")
            if not keep_going:
                break
    return failures


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--file", required=True)
    ap.add_argument("--out", help="fichier de compte rendu (en plus de l'affichage)")
    ap.add_argument("--var", action="append", default=[], metavar="NOM=VALEUR")
    ap.add_argument("--keep-going", action="store_true")
    a = ap.parse_args()
    variables = dict(v.split("=", 1) for v in a.var)

    from session import get_spark
    spark = get_spark("run_sql")
    out = open(a.out, "w") if a.out else None

    def write(text):
        print(text, end="")
        if out:
            out.write(text)

    write(f"# {a.file} exécuté le {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC\n")
    with open(a.file) as fh:
        failures = run(spark, fh.read(), variables, a.keep_going, write)
    if out:
        out.close()
    spark.stop()
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
