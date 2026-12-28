# Choix de REPLAY_SPEED (décision D5)

Commande : `REPLAY_FILE=/data/replay/yellow_tripdata_2025-07.parquet python ingestion/producer.py --analyze`
Date de la mesure : ____ ; fichier : ____ (taille ____ ; courses rejouées ____ ; événements ____).

Débit réel (événements/s) en fenêtres glissantes de 10 min d'horloge murale :

| Vitesse | Min | P5 | Médiane | Moyenne | Max |
|---|---|---|---|---|---|
| x10 | | | | | |
| x20 | | | | | |
| x30 | | | | | |
| x40 | | | | | |

**Facteur retenu : x____** (plus petit facteur dont le minimum dépasse 12 ev/s, soit 10 ev/s + 20 % de marge).
Pic à ce facteur : ____ ev/s (à comparer à la capacité du streaming mesurée dans `etat_streaming.md`).
