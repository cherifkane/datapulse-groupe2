"""Construction de la SparkSession commune aux jobs batch (Mouslimatou).

Règles du projet (contrat d'équipe, D3) :
  * Les horodatages de la TLC sont en heure locale de New York, SANS fuseau.
    On ne les convertit jamais. Pour que Spark ne les décale pas, TOUTE session
    (batch, streaming, tests) fixe spark.sql.session.timeZone = UTC : la valeur
    stockée est alors exactement l'heure affichée par la TLC.
  * Le catalogue Iceberg « lake » (JDBC sur PostgreSQL) est le catalogue PAR DÉFAUT :
    on écrit donc `g2_bronze.yellow_trips_raw`, qui vaut `lake.g2_bronze.yellow_trips_raw`.
  * Sur le cluster, « lake » est déjà déclaré dans spark-defaults.conf (infra/spark) :
    la session n'ajoute rien. Hors cluster, définir ICEBERG_JDBC_URI, ICEBERG_JDBC_USER,
    ICEBERG_JDBC_PASSWORD et ICEBERG_WAREHOUSE pour déclarer le catalogue ici.

Variables d'environnement facultatives : ICEBERG_CATALOG_NAME (défaut : lake),
SHUFFLE_PARTITIONS (défaut : 16)
"""
import os

from pyspark.sql import SparkSession

CATALOG = os.getenv("ICEBERG_CATALOG_NAME", "lake")


def get_spark(app_name: str, with_catalog: bool = True) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        # Parquet « sans fuseau » lu comme TIMESTAMP classique (valeur inchangée).
        .config("spark.sql.parquet.inferTimestampNTZ.enabled", "false")
        # À régler par mesures selon la mémoire de l'exécuteur (plan S3-J1).
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "16"))
    )
    if with_catalog and "ICEBERG_JDBC_URI" in os.environ:
        c = f"spark.sql.catalog.{CATALOG}"
        builder = (
            builder.config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config(c, "org.apache.iceberg.spark.SparkCatalog")
            .config(f"{c}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
            .config(f"{c}.uri", os.environ["ICEBERG_JDBC_URI"])
            .config(f"{c}.jdbc.user", os.environ["ICEBERG_JDBC_USER"])
            .config(f"{c}.jdbc.password", os.environ["ICEBERG_JDBC_PASSWORD"])
            .config(f"{c}.warehouse", os.environ["ICEBERG_WAREHOUSE"])
            .config("spark.sql.defaultCatalog", CATALOG)
        )
    spark = builder.getOrCreate()
    if with_catalog:
        spark.sql(f"USE {CATALOG}")  # garantit le catalogue par défaut, même sans variables d'env.
    return spark
