# Streaming DataPulse (Gorgui)

Kafka `trips` → **bronze** (brut) + **silver** (nettoyé) + indicateurs **1 à 5** → `gold.indicateurs_temps_reel` + Cassandra.

| Fichier | Rôle |
|---|---|
| `indicators.py` | point d'entrée `spark-submit` : démarre les 5 requêtes |
| `pipeline.py` | assemblage des requêtes (sources, fenêtres, `foreachBatch`) |
| `stream_common.py` | transformations pures : parsing, nettoyage, fenêtres, écarts, référence pondérée |
| `sinks.py` | écritures idempotentes : Iceberg (`MERGE`) et Cassandra |
| `reference.py` | cache rechargé des tables `gold.ref_*` |
| `contract.py` | noms de tables/colonnes, seuils et variables d'environnement (un seul endroit à modifier) |
| `progress_log.py` | une ligne `[PROGRESS]` par lot (état, durée, lignes écartées par la watermark) |
| `submit_streaming.sh` | commande `spark-submit` (paquets, 1 cœur, mémoire) |
| `dev/` | fausses tables de référence (tests locaux uniquement, jamais pour le rapport) |

## Lancer
1. Déposer le Parquet de juillet 2025 dans `data/replay/yellow_tripdata_2025-07.parquet` (dossier ignoré par git).
2. Démarrer le socle (`docker compose up -d`), puis créer les tables Iceberg du flux :
   `docker compose exec spark-thrift /opt/spark/bin/spark-sql -f /sql/10_streaming_tables.sql`
   (le schéma Cassandra est créé tout seul par `cassandra-init`). Les tables `lake.gold.ref_*` de Mouslimatou doivent exister ; sinon le flux tourne sans écart (références vides).
3. `docker compose up -d producer streaming`.
4. Suivre : `docker logs -f streaming | grep -E "PROGRESS|lot "` et `docker logs -f producer | grep RATE`.

## Tester (sans Kafka ni Iceberg)
`pip install pyspark pyarrow numpy pytest confluent-kafka && pytest tests/test_producer_events.py tests/test_streaming_logic.py tests/test_streaming_windows.py`

## Arrêt / redémarrage
Le job reprend au checkpoint `hdfs://…/checkpoints/streaming/<requête>`. Pour **repartir de zéro** (changement de `SHUFFLE_PARTITIONS`, de pas de fenêtre ou de schéma d'état) il faut supprimer les checkpoints : `hdfs dfs -rm -r /checkpoints/streaming`. Le producteur a son propre état (`data/replay/producer_state.json`) : le supprimer pour redémarrer le rejeu au 1er juillet.
