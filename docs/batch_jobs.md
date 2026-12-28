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

Les 6 mois : `spark/batch/run_pipeline.sh` enchaîne init, puis bronze, silver et étoile mois par mois, puis
références et indicateurs une seule fois, puis les comptages. Il consigne la durée de chaque étape dans
`docs/mesures/pipeline_temps.csv` (utile pour régler `SHUFFLE_PARTITIONS`) et les lignes par zone dans
`docs/mesures/lignes_par_zone.json`. Rejouer un mois : `run_pipeline.sh 2025-03-01` (même résultat).
```
docker compose exec airflow-scheduler bash /opt/jobs/batch/run_pipeline.sh
```
Le dossier `sql/` est monté dans `/opt/sql` du planificateur (`init_lakehouse.py` le trouve seul).
Pour le DAG, `silver_to_gold.py` s'appelle en deux temps : `--steps star` à chaque mois, puis une fois
`--steps refs,aggs` après le dernier mois (les références portent sur tout l'historique chargé).

Captures horodatées (L3-2, L3-5) : `spark-submit spark/batch/run_sql.py --file sql/verify_queries.sql
--out docs/captures/l3-5_verification.txt`. Pour `sql/iceberg_demos.sql`, ajouter `--var id=<snapshot_id>`
et `--keep-going`.

## Tests

```
pip install -r requirements-dev.txt     # pyspark 3.5.3 + pytest (Java 11/17/21 requis)
pytest tests/                           # ≈ 1 min, aucun service Docker nécessaire
```
La cible `make test` et la CI (`.github/workflows/ci.yml`, Java 17) existent déjà.
