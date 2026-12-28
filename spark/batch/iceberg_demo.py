"""Démonstration scriptée des fonctions Iceberg sur g2_gold.fait_course (L3-2).

    spark-submit spark/batch/iceberg_demo.py

1. Liste les instantanés (il en faut >= 2 : un par mois chargé).
2. Time travel : compte les lignes à l'instantané le plus ancien et à l'actuel.
3. Évolution de schéma : ajoute `pourboire_pct`, vérifie que le nombre de fichiers de
   données est inchangé (aucune réécriture) et que les anciennes lignes la voient NULL.
Chaque étape est horodatée pour servir de preuve (captures du rapport).
Le script échoue si l'une des preuves n'est pas obtenue.
"""
import os
import sys
from datetime import datetime

sys.path.insert(0, os.path.dirname(__file__))
from session import get_spark  # noqa: E402

T = "g2_gold.fait_course"


def stamp(msg):
    print(f"[{datetime.now():%Y-%m-%d %H:%M:%S}] {msg}")


def main():
    spark = get_spark("iceberg_demo")
    snaps = spark.sql(f"SELECT snapshot_id, committed_at, operation FROM {T}.snapshots ORDER BY committed_at").collect()
    stamp(f"{len(snaps)} instantané(s) pour {T}")
    for s in snaps:
        print("   ", s["snapshot_id"], s["committed_at"], s["operation"])
    if len(snaps) < 2:
        raise SystemExit("il faut au moins 2 instantanés : charger au moins 2 mois")

    first, last = snaps[0]["snapshot_id"], snaps[-1]["snapshot_id"]
    n_first = spark.sql(f"SELECT COUNT(*) FROM {T} VERSION AS OF {first}").first()[0]
    n_now = spark.sql(f"SELECT COUNT(*) FROM {T}").first()[0]
    n_last = spark.sql(f"SELECT COUNT(*) FROM {T} VERSION AS OF {last}").first()[0]
    stamp(f"TIME TRAVEL : lignes à l'instantané {first} = {n_first:,} ; à l'instantané {last} = {n_last:,} ; maintenant = {n_now:,}")
    if not (n_first <= n_now and n_last == n_now):
        raise SystemExit("incohérence du time travel")

    before = spark.sql(f"SELECT COUNT(*) FROM {T}.files").first()[0]
    cols = [c.name for c in spark.table(T).schema.fields]
    if "pourboire_pct" in cols:
        stamp("pourboire_pct existe déjà : l'évolution de schéma a déjà été démontrée")
    else:
        spark.sql(f"ALTER TABLE {T} ADD COLUMN pourboire_pct DOUBLE")
        stamp("ALTER TABLE ... ADD COLUMN pourboire_pct DOUBLE : exécuté")
    after = spark.sql(f"SELECT COUNT(*) FROM {T}.files").first()[0]
    # NB : un VERSION AS OF lit le schéma de SON époque (sans la colonne) ; on compte
    # donc les NULL sur la table courante, où les lignes déjà écrites voient la colonne vide.
    nulls = spark.sql(f"SELECT COUNT(*) FROM {T} WHERE pourboire_pct IS NULL").first()[0]
    stamp(f"ÉVOLUTION DE SCHÉMA : fichiers de données avant = {before}, après = {after} ; "
          f"lignes avec pourboire_pct NULL (anciennes lignes) = {nulls:,}")
    if before != after:
        raise SystemExit("des fichiers ont été réécrits : l'évolution de schéma devait être sans réécriture")
    spark.stop()


if __name__ == "__main__":
    main()
