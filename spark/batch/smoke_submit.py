"""Test d'intégration Airflow -> Spark (D10) : le pilote tourne ici, les exécuteurs sur le worker."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("smoke_submit").getOrCreate()

# 1. Un calcul réparti : il force le démarrage d'exécuteurs sur le worker.
total = spark.range(1_000_000).selectExpr("sum(id) AS total").first()["total"]
print(f"SMOKE_SUM={total}")  # attendu : 499999500000

# 2. Le catalogue Iceberg « lake » est accessible depuis Airflow.
spark.sql("SHOW NAMESPACES IN lake").show()

spark.stop()
