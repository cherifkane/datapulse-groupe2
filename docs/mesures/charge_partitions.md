# Charge par partition (G2-2 / G3-4)

Commande : `python ingestion/tools/measure_partitions.py --bootstrap kafka:9092 --topic trips`
Date : ____ ; messages depuis le début de la rétention : ____.

| Partition | Messages | Part |
|---|---|---|
| 0 | | |
| 1 | | |
| 2 | | |

Rapport max/min : ____. Commentaire à rédiger : les zones les plus actives (aéroports JFK et LaGuardia, Midtown, Upper East Side)
sont dans la partition ____ ; la clé est `pu_location_id` (ordre garanti par zone), donc un déséquilibre est attendu.
Alternative écartée : clé `trip_id` (répartition uniforme mais plus d'ordre garanti entre les deux événements d'une course).
Capture : `docs/captures/ch05/AAAAMMJJ-HHMM_kafdrop_partitions.png`
