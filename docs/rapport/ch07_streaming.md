<!-- Fragment du chapitre 7 (Traitements) - partie streaming. Auteur : Cherif Gorgui KITAL.
     [À MESURER] = valeur à relever sur la plateforme (docs/mesures/). -->

## 7.x Traitements temps réel : Spark Structured Streaming

### Vue d'ensemble

Un seul programme Spark (`spark/streaming/indicators.py`) lance cinq requêtes de streaming indépendantes sur le topic `trips`, chacune avec son propre checkpoint sur HDFS :

| Requête | Rôle | Sortie | Cadence |
|---|---|---|---|
| `bronze_archive` | archive le message Kafka tel quel | `bronze.trip_events_raw` (puits Iceberg) | 60 s |
| `silver_events` | nettoie et dédoublonne ; les rejets vont en quarantaine | `silver.trip_events`, `silver.trip_events_quarantine` | 60 s |
| `ind1_ind4` | courses démarrées sur 60 min, comparées à l'historique | gold + Cassandra | 30 s |
| `ind2` | courses par minute sur le réseau | gold + Cassandra | 30 s |
| `ind3_ind5` | durée moyenne sur 15 min, comparée à la médiane | gold + Cassandra | 30 s |

Plusieurs requêtes plutôt qu'une : Spark n'autorise pas plusieurs agrégations dans un même flux, et la panne du silver ne doit pas dépendre de celle des indicateurs. Le coût est de lire le topic cinq fois, négligeable au débit visé.

Le code est séparé en deux couches pour être testable : `stream_common.py` ne contient que des transformations de DataFrames (testées avec une session Spark locale, sans Kafka), `sinks.py` contient toutes les écritures (Iceberg, Cassandra).

### Lecture, schéma et nettoyage

Le message est lu avec un **schéma JSON explicite** (`from_json`). Les horodatages sont convertis avec `try_cast` : un horodatage illisible donne `NULL` et finit en quarantaine, au lieu de faire échouer toute la requête (Spark 4 est en mode ANSI par défaut et lèverait une exception ; cas détecté par un test). Le fuseau de session est fixé à UTC pour que `event_time` conserve exactement l'heure locale de New York, jamais convertie (décision D3).

Règles de nettoyage, appliquées dans cet ordre (le premier motif rencontré est retenu) :

| Motif de rejet | Règle |
|---|---|
| `json_invalide_ou_champ_manquant` | JSON illisible, `trip_id`, `event_type` ou `event_time` manquant |
| `type_evenement_inconnu` | ni `prise_en_charge` ni `depose` |
| `zone_depart_invalide` | `pu_location_id` hors de 1 à 263 (264 et 265 = zones inconnues) |
| `zone_arrivee_invalide` | idem pour `do_location_id` (dépose) |
| `duree_aberrante` | durée < 60 s ou > 6 h (dépose) |
| `distance_aberrante` | distance < 0 ou > 100 miles (dépose) |
| `montant_negatif` | montant < 0 (dépose) |

Ces seuils doivent rester identiques à ceux du silver batch (chapitre 6, [À CONFIRMER avec Mouslimatou]) : sinon l'indicateur 5 comparerait une moyenne en direct calculée sur un ensemble de courses à une médiane historique calculée sur un autre. [À COMPLÉTER : pourcentage d'événements rejetés par motif sur 1 h de flux, depuis `silver.trip_events_quarantine`.]

### Watermark et dédoublonnage

Chaque requête d'indicateur applique `withWatermark("event_time", "10 minutes")`, puis `dropDuplicates(["trip_id", "event_type", "event_time"])`.

- **Watermark** = plus grand `event_time` vu − 10 min. Un événement plus ancien que la watermark est **ignoré par les indicateurs** ; il n'est pas perdu pour autant : il reste dans le bronze (brut) et dans le silver (qui n'applique pas de watermark). Les états des fenêtres terminées sont purgés, ce qui borne la mémoire.
- **Dédoublonnage.** Le producteur est « au moins une fois » : après un redémarrage il rejoue jusqu'à 10 s d'événements. `event_time` fait partie de la clé de dédoublonnage pour que l'état soit purgé avec la watermark. Le silver dédoublonne par `MERGE` sur la même clé.
- **Précision mesurée par test.** Avec le temps simulé maximal à 11:58, la watermark vaut 11:48 : un événement de 11:47 est ignoré, un événement de 11:49 est compté. Un test automatique vérifie ces deux bornes, le dédoublonnage d'un événement vu avant un redémarrage, et la restauration de l'état depuis le checkpoint.

*Remarque d'exactitude : à `REPLAY_SPEED` = x20, 10 minutes simulées de tolérance ne font que 30 s réelles. La tolérance est donc exprimée en temps simulé ; elle couvre l'écart de progression entre partitions Kafka, mais pas une panne du producteur.*

### Fenêtres et choix du pas de glissement

| Indicateur | Fenêtre | Pas | Clé | Valeur |
|---|---|---|---|---|
| 1 | 60 min | 5 min | zone de départ | nombre de courses démarrées |
| 2 | 5 min | 1 min | réseau | courses par minute (= nombre / 5) |
| 3 | 15 min | 5 min | zone de départ | durée moyenne des courses terminées (s) |

Une prise en charge appartient à `fenêtre / pas` fenêtres glissantes ; l'état de l'indicateur 1 est de l'ordre de *zones × (60 / pas + marge de watermark)*. Avec un pas de 5 min : 263 zones × 12 ≈ 3 200 groupes ; avec un pas de 1 min : 263 × 60 ≈ 15 800, soit 5 fois plus d'état et 5 fois plus de lignes à écrire à chaque lot, pour une résolution (1 min simulée = 3 s réelles à x20) que le tableau de bord, rafraîchi toutes les 60 s, ne peut de toute façon pas afficher. Le pas de 5 min est retenu. Taille de l'état mesurée : [À MESURER : `state_rows` et `state_bytes` dans les lignes `[PROGRESS]` du journal, pas de 5 min puis pas de 1 min via `IND1_SLIDE`].

L'indicateur 2 est un cas très différent : une seule clé (le réseau), donc l'état est minuscule quel que soit le pas ; le pas de 1 min est donc gratuit.

### Jointure flux-statique : indicateurs 4 et 5

- **Indicateur 4** = (courses de la fenêtre − moyenne historique) / moyenne historique, avec la moyenne de `gold.ref_historique_demande` (zone × jour de semaine × heure). Cette table donne une moyenne **par heure calendaire**, alors qu'une fenêtre glissante de 60 min (13:35 – 14:35) chevauche deux heures. La référence est donc la **moyenne pondérée par le chevauchement** (ici 25/60 de l'heure 13 et 35/60 de l'heure 14). Utiliser seulement « l'heure de la fin de fenêtre » biaiserait l'écart quand la demande monte ou descend vite (matin, soir) ; le calcul pondéré, y compris le passage de minuit, est couvert par un test.
- **Indicateur 5** = (durée moyenne en direct − médiane historique de la zone) / médiane, affiché seulement à partir de 10 courses dans la fenêtre. Limite à signaler : on compare une **moyenne** à une **médiane** (choix de la fiche de cadrage) ; la durée des courses étant asymétrique, l'écart est légèrement positif même en situation normale. Il faut lire l'indicateur comme une variation, pas comme une valeur absolue.
- Une référence nulle ou absente donne un écart `NULL` (jamais une division par zéro).
- **Rechargement.** Les tables de référence sont relues depuis Iceberg au plus toutes les heures, sans redémarrage : une table recalculée chaque nuit par le DAG est donc prise en compte. Tant qu'une table n'existe pas, les indicateurs 1 à 3 sont publiés avec un écart vide.
- La jointure est faite dans `foreachBatch` (petites tables diffusées en *broadcast*) plutôt que comme jointure déclarée dans le plan de streaming, pour contrôler explicitement quand la référence est rechargée.

### Sorties idempotentes et reprise

| Sortie | Mécanisme | Pourquoi un rejeu est sans danger |
|---|---|---|
| `gold.indicateurs_temps_reel` | `MERGE INTO` sur (indicateur, zone, fin de fenêtre) | mise à jour de la même ligne |
| Cassandra (`demand_zone_current`, `duration_zone_current`, `network_rate`, `pipeline_heartbeat`) | écriture = upsert sur la clé primaire | même clé, même ligne |
| `silver.trip_events` | `MERGE` insert-seul sur (trip, type, heure) | un événement déjà présent n'est pas réinséré |
| `bronze.trip_events_raw` | puits de streaming Iceberg | mémorise l'époque déjà validée |

Le mode de sortie des agrégations est `update` : chaque lot ne contient que les fenêtres modifiées. Un échec d'écriture est retenté 3 fois, puis la requête échoue volontairement : le conteneur redémarre et Spark reprend au checkpoint, plutôt que de perdre des données en silence. Les colonnes `NULL` sont écrites telles quelles (`ignoreNulls=false`) : si l'écart à l'historique devient indisponible (référence absente, moins de 10 courses), l'ancienne valeur doit être effacée plutôt que de rester affichée par erreur. Au prix de quelques *tombstones*, négligeables avec une ligne par zone.

Chaque ligne d'indicateur porte `ingest_ts_max` (le plus récent `ingest_ts` des événements de la fenêtre) et `maj_ts` (instant d'écriture) : c'est ce qui permet de mesurer la fraîcheur et la latence de bout en bout.

### Dimensionnement

`spark.sql.shuffle.partitions` est ramené de 200 (défaut) à 6 : avec 200, chaque requête garderait 200 petits états pour quelques milliers de groupes. Cette valeur est figée dans le checkpoint au premier lancement. Le job est limité à 1 cœur et environ 1,8 Go (pilote + exécuteur) pour laisser le reste du cluster aux jobs batch. `maxOffsetsPerTrigger` borne la taille d'un lot, donc la mémoire.

### Résultats

| Mesure | Résultat | Fichier |
|---|---|---|
| Latence de bout en bout (`ingest_ts` → Cassandra) | [À MESURER] | `docs/mesures/latence_bout_en_bout.md` |
| Fraîcheur (âge de la donnée la plus récente) | [À MESURER] | idem |
| Événement en retard : ignoré / compté | [À MESURER] | `docs/mesures/evenement_en_retard.md` |
| Taille de l'état, durée d'un lot, mémoire | [À MESURER] | `docs/mesures/etat_streaming.md` |

### Tests

33 tests automatiques (`tests/test_producer_*.py`, `tests/test_streaming_*.py`) : contrat d'événement, ordre et clé, boucle de 35 jours, reprise, cadencement sur horloge simulée, règles de nettoyage (un test par motif et par borne), calcul de l'écart, référence pondérée, et trois scénarios de streaming sur source fichier (indicateurs 1 à 5, absence de références, watermark et redémarrage). Ils s'exécutent sans Kafka ni Iceberg. Ils ne couvrent donc **pas** les écritures Iceberg/Cassandra ni la lecture Kafka réelle, validées seulement par les essais sur la plateforme.

### Limites connues

- En mode `update`, une zone sans nouvel événement n'émet pas de nouvelle ligne : le tableau de bord doit afficher « 0 » pour une zone absente de la dernière fenêtre, pas sa dernière valeur connue.
- La watermark est globale au flux, donc une partition en retard (ou une panne de producteur) peut faire ignorer des événements valides.
- Le silver et le gold reçoivent des micro-lots toutes les 30 à 60 s : beaucoup de petits fichiers Iceberg (voir chapitre 11).
