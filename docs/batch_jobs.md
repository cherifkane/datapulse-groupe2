# Jobs batch : commandes et paramètres (pour le DAG de Dieynaba)

Tous les jobs prennent `--date AAAA-MM-JJ` : **le mois qui contient cette date** est traité (D2).
Relancer la même date donne le même résultat (remplacement atomique de la partition du mois).
Catalogue : sur le cluster, `lake` est déjà configuré par `spark-defaults.conf` (rien à passer). Hors cluster, définir `ICEBERG_JDBC_URI`, `ICEBERG_JDBC_USER`, `ICEBERG_JDBC_PASSWORD`, `ICEBERG_WAREHOUSE`. Optionnel : `HDFS_BRONZE_ROOT`, `SHUFFLE_PARTITIONS`. Aucune valeur en dur.

| Ordre | Tâche Airflow | Commande | Code de sortie ≠ 0 si |
|---|---|---|---|
| 0 | init (une fois, sans danger à répéter) | `spark-submit spark/batch/init_lakehouse.py` | DDL invalide |
| 1 | bronze | `spark-submit spark/batch/bronze_load.py --date {{ ds }}` | fichiers absents dans HDFS |
| 2 | silver | `spark-submit spark/batch/bronze_to_silver.py --date {{ ds }}` | bronze vide, ligne perdue (bronze ≠ silver + quarantaine) |
| 3 | gold | `spark-submit spark/batch/silver_to_gold.py --date {{ ds }}` | silver vide, clé orpheline |
| 4 | comptages | `spark-submit spark/batch/table_counts.py --json mesures/lignes_par_zone.json` | – |
| 5 | (chargement Cassandra) | `serving/load_batch.py` (Mouhamad) | – |

Les jobs importent leurs voisins : lancer avec `--py-files spark/batch/session.py,spark/batch/io_utils.py,spark/batch/transforms.py`
si le mode de déploiement Spark n'est pas `client`. Les jars Iceberg et le pilote PostgreSQL viennent de
`infra/VERSIONS.md` (Mouhamad), pas des jobs.

Les 6 mois : boucle sur les mois, ou 6 exécutions du DAG avec `ds` = 2025-01-01 … 2025-06-01.
Les contrôles qualité du DAG peuvent réutiliser `table_counts.py` et les requêtes de `sql/verify_queries.sql`.

## Tests

```
pip install -r requirements-dev.txt     # pyspark 3.5.3 + pytest (Java 11/17/21 requis)
pytest tests/                           # ≈ 1 min, aucun service Docker nécessaire
```
Ligne à ajouter au Makefile racine : `test:\n\tpytest tests/`.
Pour la CI (`.github/workflows/ci.yml`) : `actions/setup-java` (temurin 17) puis les deux commandes ci-dessus.
