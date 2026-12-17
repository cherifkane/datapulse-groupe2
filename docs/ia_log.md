# Journal d'usage des outils d'IA générative
Une ligne par usage : date, membre, outil, partie concernée, vérifications effectuées.
Sert à rédiger l'annexe E du rapport.

| Date | Membre | Outil | Partie concernée | Vérifications effectuées |
|------|--------|-------|------------------|--------------------------|
| 2026-12-12 | Mouslimatou MBENGUE | Claude (Anthropic) | `spark/batch/*`, `sql/01-03`, `mapreduce/*`, `tests/*`, brouillons `docs/rapport/ch06`, `ch07` | relecture ligne à ligne du code ; pytest tests/ exécuté (58 tests passent) ; seuils de nettoyage vérifiés avec le profilage de Dieynaba|
| 2026-12-12 | Gorgui | Claude (Anthropic) | Producteur Kafka, job Spark Structured Streaming (indicateurs 1 à 5), tests, chapitres 5 / 7 / 11 du rapport, scénario vidéo | Code généré par Claude, à relire ligne par ligne par Gorgui avant le commit. 33 tests automatiques passés sous Spark 3.5 et 4. NON testé sur la vraie plateforme (Kafka, Iceberg, Cassandra) : à faire au premier lancement du compose. Vérification par Gorgui : relecture du code et lancement des tests |
| 2026-12-17 | Mouslimatou MBENGUE | Claude (Anthropic) | S3 : run_pipeline.sh, run_sql.py, montage sql d'Airflow, maintenance.sql, test_run_sql.py, sections 6.5 et 7.5-7.6 des chapitres | [A COMPLETER : relecture ; pytest tests/ ; execution de run_pipeline.sh sur le cluster ; captures verifiees] |
