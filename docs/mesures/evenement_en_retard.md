# Événement en retard et watermark (G3-4)

Règle à vérifier : un événement plus vieux que (temps simulé maximal - 10 min) est ignoré par les indicateurs,
mais conservé dans le bronze et le silver.

## Protocole
1. Relever le temps simulé courant dans le journal du producteur (`sim_time=...`) : SIM_NOW.
2. Noter l'état avant : `SELECT window_end, trips_60m FROM demand_zone_current WHERE zone_id=2;`
   (zone 2 = Jamaica Bay, presque jamais utilisée : la valeur bouge peu).
3. Injecter un événement **en retard** de 90 min (au-delà de la watermark) :
   `python ingestion/tools/inject_event.py --bootstrap kafka:9092 --zone 2 --sim-now "SIM_NOW" --late-min 90`
4. Attendre 2 cadences (60 s), relire la requête de l'étape 2.
5. Injecter un événement **à l'heure** (retard de 3 min, deux fois moins que la tolérance de 10 min) : `--late-min 3`. Attendre, relire.
6. Retrouver les deux événements dans le silver et le bronze :
   `SELECT trip_id, event_time FROM lake.silver.trip_events WHERE trip_id LIKE 'TEST-%';`

## Résultats attendus et observés

| Événement | event_time | Attendu dans les indicateurs | Observé | Dans silver ? |
|---|---|---|---|---|
| Retard 90 min | | ignoré | | oui |
| Retard 3 min | | compté (+1 sur les fenêtres de 60 min qui le contiennent) | | oui |

Preuve complémentaire : `numRowsDroppedByWatermark` (journal `[PROGRESS]`, champ `dropped_by_watermark`) augmente après l'étape 3.
Captures : `docs/captures/ch07/AAAAMMJJ-HHMM_watermark_avant.png`, `..._apres_retard.png`, `..._apres_alheure.png`.
Nettoyage : les événements `TEST-*` sont à exclure des analyses (ou à supprimer du silver après la démonstration).
