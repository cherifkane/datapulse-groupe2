# Latence de bout en bout et fraîcheur (G3-4)

Définition : latence = `maj_ts - ingest_ts` d'une ligne de Cassandra (de l'émission du dernier message de la fenêtre
par le producteur à l'écriture de la ligne). Les deux horloges sont réelles et en UTC.
Commande : `python ingestion/tools/latency_check.py --host cassandra --samples 20`

Conditions : REPLAY_SPEED ____ ; TRIGGER_SECONDS ____ ; débit ____ ev/s ; date ____.

| Mesure | Valeur |
|---|---|
| Latence min / médiane / max | |
| Fraîcheur (âge de la donnée la plus récente) | |
| Seuil de l'énoncé (< 5 min) | tenu / non tenu |

À attendre : la latence est dominée par la cadence de déclenchement (30 s) + la durée du lot, pas par Kafka.
Répéter la mesure 3 fois à des moments différents et noter la dispersion.
