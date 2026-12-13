# Versions figées

Personne ne change une version sans l'annoncer au groupe (décision D6).
Dernière mise à jour : 13 décembre 2026 (Mouhamad).

## Socle (étape 1)

| Composant | Image | Rôle | Vérifiée (`check-images.sh`) |
|---|---|---|---|
| HDFS (NameNode, DataNode) | `apache/hadoop:3.4.1` | stockage distribué, réplication 1 | à compléter |
| Kafka (mode KRaft) | `apache/kafka:3.9.0` | bus d'événements, 1 broker | à compléter |
| Kafdrop | `obsidiandynamics/kafdrop:4.1.0` | interface d'administration Kafka | à compléter |

## Candidats pour les étapes suivantes (à confirmer avant usage)

Spark 3.5.x (Scala 2.12, Java 17), runtime Iceberg `iceberg-spark-runtime-3.5_2.12`,
connecteur Kafka `spark-sql-kafka-0-10_2.12` (même version que Spark),
connecteur Cassandra `spark-cassandra-connector_2.12` (série 3.5),
Cassandra 4.1, PostgreSQL 16, Airflow 2.10.x, Grafana 11.x.
Les numéros exacts seront figés ici à l'étape où chaque service est ajouté.

## Choix HDFS à justifier dans le rapport

- Facteur de réplication : 1 (un seul DataNode ; profil léger de l'énoncé).
- Taille de bloc : 128 Mio (valeur par défaut, adaptée à des fichiers Parquet mensuels).