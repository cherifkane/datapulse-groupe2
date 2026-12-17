"""Écritures Iceberg idempotentes et dates de partition."""
import logging
from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

log = logging.getLogger("datapulse.io")


def month_bounds(ds: str) -> tuple[date, date]:
    """Décision D1/D2 : `ds` désigne le mois qui le contient.

    Retourne (premier jour du mois, premier jour du mois suivant).
    '2025-03-17' -> (2025-03-01, 2025-04-01).
    """
    d = date.fromisoformat(ds)
    start = d.replace(day=1)
    nxt = (start + timedelta(days=32)).replace(day=1)
    return start, nxt


def align_to_table(spark: SparkSession, df: DataFrame, table: str) -> DataFrame:
    """Aligne `df` sur le schéma courant de la table Iceberg.

    * colonne absente du DataFrame  -> NULL (utile après un ALTER TABLE ADD COLUMN)
    * colonne en trop dans le DataFrame -> ignorée, avec un avertissement
    Les jobs continuent donc de fonctionner après une évolution de schéma.
    """
    target = spark.table(table).schema
    have = {c.lower(): c for c in df.columns}
    cols = []
    for f in target.fields:
        src = have.get(f.name.lower())
        cols.append(
            (F.col(src) if src else F.lit(None)).cast(f.dataType).alias(f.name)
        )
    extra = set(have) - {f.name.lower() for f in target.fields}
    if extra:
        log.warning("Colonnes ignorées (absentes de %s) : %s", table, sorted(extra))
    return df.select(*cols)


def replace_where(spark: SparkSession, df: DataFrame, table: str, condition=None) -> None:
    """Remplace ATOMIQUEMENT (un seul instantané) les lignes qui vérifient
    `condition`, puis insère `df`. Relancer le job produit le même contenu :
    c'est ce qui rend les chargements idempotents (Étape 1.3 de l'énoncé).

    condition=None : remplacement complet de la table (petites tables, refs).
    La condition doit porter sur la colonne de partition (ou sa transformation)
    pour qu'Iceberg supprime des fichiers entiers (suppression de métadonnées).
    """
    cond = F.lit(True) if condition is None else condition
    aligned = align_to_table(spark, df, table)
    aligned.writeTo(table).overwrite(cond)
