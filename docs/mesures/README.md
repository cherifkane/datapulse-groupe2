# Protocole de mesure du flux (G2-2 et G3-4)

Aucun chiffre de ce dossier ne doit venir du faux mois de développement
(`ingestion/tools/make_sample_month.py`). **Toutes les mesures se font sur la plateforme réelle,
avec le vrai fichier de juillet 2025**, flux et streaming en marche, et on note les conditions
(`docker stats`, vitesse, date). Un fichier = un tableau rempli + une capture horodatée dans `docs/captures/`.

| Fichier | Commande | Ce qu'on conclut |
|---|---|---|
| `choix_replay_speed.md` | `python ingestion/producer.py --analyze` | facteur retenu (décision D5) |
| `debit_producteur.md` | `docker logs producer > p.log && python ingestion/tools/measure_rate.py p.log` | >= 10 ev/s soutenus sur 10 min |
| `charge_partitions.md` | `python ingestion/tools/measure_partitions.py --bootstrap kafka:9092` | déséquilibre dû à la clé |
| `latence_bout_en_bout.md` | `python ingestion/tools/latency_check.py --host cassandra` | latence ingest_ts -> Cassandra, fraîcheur < 5 min |
| `evenement_en_retard.md` | voir ce fichier | ignoré au-delà de la watermark, compté en deçà |
| `etat_streaming.md` | `docker logs streaming \| grep '\[PROGRESS\]'` + `docker stats` | état, durée de lot, mémoire |

Chaque fichier ci-dessous contient déjà le tableau à remplir.
