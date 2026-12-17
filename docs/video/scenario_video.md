# Scénario de la vidéo de démonstration (G3-5) : 9 minutes

**Objectif** : suivre UN événement de la source jusqu'au tableau de bord, puis exécuter `verify.sh`. Cible : 9 min (le barème demande 8 à 10).
**À enregistrer** : après le gel du code (S3 J5), plateforme **en ligne**, avec le vrai flux en marche. Publier en lien **non répertorié**, tester le lien depuis un autre compte, donner le lien à Mouhamad (GRADING.md).

## Avant d'enregistrer (checklist)
- [ ] Plateforme en ligne, `docker compose ps` tout sain, producteur et streaming en marche depuis > 30 min (pour avoir des fenêtres et des données gold).
- [ ] 7 onglets ouverts et connectés, dans l'ordre du scénario : terminal, Kafdrop, interface Spark (Structured Streaming), Spark SQL / Thrift (client SQL), cqlsh (terminal), Grafana, terminal `verify.sh`.
- [ ] Aucun mot de passe visible : ne pas ouvrir `.env`, masquer les barres d'adresses avec jeton, utiliser le compte correcteur dans Grafana.
- [ ] Police du terminal agrandie ; résolution 1080p ; micro testé ; notifications coupées.
- [ ] Choisir à l'avance une zone très active (ex. 161, Midtown Center) pour que l'événement fasse visiblement bouger l'indicateur 1.
- [ ] Répéter 2 fois avec le chronomètre. Préparer les commandes dans un fichier à copier-coller (ne pas taper en direct).

## Déroulé minuté

| Temps | Écran | Ce qu'on montre | Ce qu'on dit (idée directrice) |
|---|---|---|---|
| 0:00–0:40 | Schéma d'architecture (ch. 3) | Le chemin : fichier TLC → producteur → Kafka → Spark → Iceberg + Cassandra → Grafana | « DataPulse rejoue juillet 2025 de New York en temps accéléré. Je vais suivre une course du début à la fin. » Rappeler : temps simulé vs temps réel. |
| 0:40–1:50 | Terminal : journal du producteur | `docker logs --tail 20 producer` : lignes `[RATE]` (≈ X ev/s, `sim_time`, `loop`) | « Deux événements par course, triés, cadencés sur une horloge monotone à x[REPLAY_SPEED]. Le débit est journalisé toutes les 10 s : [valeur] événements par seconde, au-dessus du seuil de 10. » |
| 1:50–2:50 | Terminal : lecture d'un message | `docker exec kafka kafka-console-consumer.sh … --topic trips --max-messages 3 --property print.key=true --property print.partition=true --property print.offset=true` → **noter le `trip_id`, la clé, la partition, l'offset** d'une prise en charge en zone 161 | « Voici l'événement. Clé = zone de départ, donc les deux événements de cette course iront dans la même partition. » Mettre le `trip_id` dans le presse-papiers. |
| 2:50–3:50 | Kafdrop | Topic `trips` : 3 partitions, offsets qui avancent ; ouvrir la partition et l'offset notés → même message | « Le même message, partition [p] offset [o]. Le déséquilibre entre partitions vient de la clé : [rapport max/min mesuré]. » |
| 3:50–5:00 | Interface Spark | Onglet *Structured Streaming* : les 5 requêtes actives (`bronze_archive`, `silver_events`, `ind1_ind4`, `ind2`, `ind3_ind5`) ; ouvrir `ind1_ind4` : débit d'entrée, durée du lot, **lignes d'état**, watermark | « Cinq requêtes, chacune avec son checkpoint sur HDFS. Watermark de 10 minutes simulées ; l'état de la requête 1 tient en [N] lignes grâce au pas de 5 minutes. » |
| 5:00–6:20 | Client SQL (Iceberg) | `SELECT * FROM bronze.trip_events_raw WHERE valeur LIKE '%<trip_id>%'` ; `SELECT * FROM silver.trip_events WHERE trip_id = '<trip_id>'` ; `SELECT * FROM gold.indicateurs_temps_reel WHERE indicateur IN ('1','4') AND zone_id = 161 ORDER BY fin_fenetre DESC LIMIT 5` | « Le brut est archivé tel quel, le silver est nettoyé et dédoublonné, le gold contient la fenêtre qui contient cette course, avec la valeur de référence historique et l'écart en pourcentage (indicateur 4). » Montrer `ecart_pct`. |
| 6:20–7:10 | cqlsh | `SELECT zone_id, window_end, trips_60m, hist_ref, deviation_pct, max_ingest_ts, written_at FROM datapulse.demand_zone_current WHERE zone_id=161;` | « Même résultat dans la base de restitution, via un upsert idempotent. `written_at − max_ingest_ts` = [latence mesurée] secondes entre l'émission et l'écriture. » |
| 7:10–8:00 | Grafana (compte correcteur) | Panneau de la zone 161 : l'indicateur 1 et l'écart ; variable de zone ; rafraîchissement 30–60 s ; légendes « temps simulé » | « Voilà où la course apparaît. Les heures affichées sont du temps simulé (heure de New York) ; la fraîcheur, elle, est en temps réel. » |
| 8:00–8:30 | Terminal | **Bonus 30 s** : démonstration de reprise. `docker restart streaming`, montrer dans le journal « reprise depuis le checkpoint », et que les valeurs gold n'ont pas de doublon (même clé, même valeur). Si le temps manque, remplacer par une phrase. | « Un redémarrage reprend au checkpoint : écritures idempotentes, aucun doublon. » |
| 8:30–9:00 | Terminal | `./verify.sh` (déjà chronométré < 2 min : accélérer le montage ou lancer avant et montrer la sortie horodatée) | « verify.sh vérifie services, dernier message Kafka, lignes bronze/silver/gold, dernier run Airflow et fraîcheur. Code de sortie 0. » Conclure en une phrase. |

## Pièges à éviter
- **Le `trip_id` se perd** si on le tape : copier-coller. Si la course est trop récente, elle n'est pas encore dans le silver (cadence 60 s) : choisir un événement lu 2 minutes plus tôt ou attendre.
- Le gold et Cassandra sont en **fenêtres** : la course n'apparaît pas comme une ligne propre, mais dans 12 fenêtres de 60 min (indicateur 1) ; le dire explicitement.
- Ne pas promettre ce qui n'est pas mesuré : citer uniquement les chiffres de `docs/mesures/`.
- Ne pas filmer `.env`, les mots de passe ni l'annexe d'identifiants.
- Tester le lien non répertorié depuis un autre compte (fenêtre privée) avant de le transmettre.

## Pour montrer le watermark (si on dépasse 9 min, couper le bonus reprise)
Mettre 30 s : injecter un événement à 90 min de retard avec `inject_event.py` puis un à 3 min ; montrer que seul le second fait bouger la valeur (protocole détaillé dans `docs/mesures/evenement_en_retard.md`).
