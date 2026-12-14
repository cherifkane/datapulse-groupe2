<!-- Fragment du chapitre 5 (Ingestion) - partie Kafka. Auteur : Cherif Gorgui KITAL.
     Les marques [À MESURER] sont à remplacer par les valeurs relevées sur la plateforme (docs/mesures/). -->

## 5.x Ingestion temps réel : Kafka et producteur de rejeu

### Rôle et principe

Le flux temps réel de DataPulse est un **rejeu** : les courses de juillet 2025 (fichier Parquet de la TLC, mois absent de l'historique batch) sont transformées en événements et publiées dans le topic Kafka `trips` à un rythme accéléré. Chaque course produit **deux événements** : `prise_en_charge` à l'heure de départ, puis `depose` à l'heure d'arrivée, qui porte la zone d'arrivée, la durée, la distance et le montant. Le consommateur (Spark Structured Streaming, chapitre 7) voit donc une ville qui « vit » : une course commence, puis se termine quelques minutes simulées plus tard.

Le rejeu garde deux horloges distinctes, qu'il ne faut jamais confondre :

| Champ | Horloge | Fuseau | Usage |
|---|---|---|---|
| `event_time` | **temps simulé** (heure de la course) | heure locale de New York, sans fuseau | fenêtres, watermark, comparaison à l'historique |
| `ingest_ts` | **temps réel** (instant d'émission) | UTC | fraîcheur, latence de bout en bout |

### Le topic `trips`

Le topic compte 3 partitions et une rétention de 24 h, sur un seul broker Kafka en mode KRaft (créé au démarrage par le script de Mouhamad). Trois partitions bornent le parallélisme de lecture de Spark à 3 tâches par requête, ce qui est suffisant pour le débit visé sur une machine à 4 cœurs ; une rétention de 24 h suffit parce que l'intégralité du brut est archivée en continu dans `bronze.trip_events_raw` : Kafka sert de tampon, pas d'archive.

### Clé de partitionnement : `pu_location_id`

La clé du message est la zone de départ (convertie en texte). Deux raisons :

1. **Ordre.** Kafka ne garantit l'ordre qu'à l'intérieur d'une partition. Les deux événements d'une course ont la même zone de départ, donc la même clé, donc la même partition : un consommateur lit toujours la prise en charge avant la dépose. Les événements d'une même zone restent aussi ordonnés entre eux.
2. **Cohérence avec les calculs.** Les indicateurs 1, 3, 4 et 5 sont agrégés par zone de départ.

Contrepartie assumée : la demande est très inégale (aéroports, Midtown), donc les partitions ne reçoivent pas la même charge. Mesure : [À MESURER : tableau messages par partition, `docs/mesures/charge_partitions.md`, rapport max/min = …]. Une clé `trip_id` donnerait une répartition quasi uniforme, mais disperserait les deux événements d'une course sur des partitions différentes et perdrait la garantie d'ordre ; le choix de l'ordre sur l'équilibre est donc délibéré. Avec 3 partitions, un déséquilibre modéré est de toute façon limité par construction.

### Le producteur (`ingestion/producer.py`)

**Choix de la bibliothèque.** `confluent-kafka` (binding de librdkafka, en C) plutôt que `kafka-python` (Python pur) : débit bien supérieur à effort égal, rappels de livraison (`on_delivery`), regroupement des envois (`linger.ms`) et surtout **producteur idempotent**, que `kafka-python` ne propose pas. Les wheels existent pour `linux/arm64`, ce qui compte si l'hébergement final est une machine Ampere.

**Construction des événements.** Le Parquet est lu avec pyarrow ; ne sont retenues que les courses qui ne casseraient pas le rejeu (horodatage ou zone manquants, dépose antérieure ou égale à la prise en charge, course qui ne tient pas entièrement dans le mois). Le nombre de lignes écartées par motif est journalisé au démarrage : [À MESURER : valeurs du vrai fichier]. Les valeurs aberrantes mais rejouables (durée de 11 h, zone 264…) restent dans le flux **volontairement** : leur nettoyage est une responsabilité du job de streaming, qui les envoie en quarantaine avec leur motif. Les événements sont triés une seule fois, avec numpy, par (heure, type, course) ; le JSON n'est construit qu'au moment de l'envoi, ce qui garde l'empreinte mémoire du producteur à environ 0,4 Go en régime établi pour un mois entier.

**Cadencement.** L'événement *i* est dû à l'instant `t_départ_boucle + (event_time[i] − event_time[0]) / REPLAY_SPEED` mesuré sur une horloge **monotone** (`time.monotonic`). On ne dort jamais une durée fixe par message : le retard d'un envoi n'est donc pas cumulé sur les suivants (pas de dérive). Si le producteur a été gelé (mise en veille de la VM, pause du conteneur), l'horloge est ré-ancrée au-delà de 30 s de retard plutôt que de relâcher une rafale de milliers d'événements d'un coup.

**Boucle.** À la fin du mois on recommence au début en ajoutant **35 jours** (5 semaines) aux horodatages et en incrémentant `replay_loop` : le temps simulé reste strictement croissant (condition nécessaire pour que la watermark de Spark avance) et le jour de semaine est conservé (condition pour la comparaison à l'historique par jour de semaine). Le trou de temps simulé entre deux boucles n'est pas attendu en temps réel. Les courses dont la dépose dépasse la fin du mois sont écartées : sans cela la fin de chaque boucle serait une longue traîne de déposes isolées, avec un débit proche de zéro pendant plusieurs dizaines de minutes réelles.

**Reprise.** La position (boucle, index) est écrite toutes les 10 s dans un fichier d'état (volume Docker) et à l'arrêt. Après un redémarrage, le rejeu reprend au même point. Sans cela, le temps simulé repartirait du 1er juillet, **plus ancien que la watermark de Spark** : tous les événements seraient alors ignorés comme tardifs jusqu'au rattrapage.

**Fiabilité.**

| Paramètre | Valeur | Effet |
|---|---|---|
| `acks` | `all` | l'écriture est confirmée par toutes les répliques synchrones |
| `enable.idempotence` | `true` | les reprises n'entraînent ni doublon ni réordonnancement |
| `max.in.flight.requests.per.connection` | 5 | maximum compatible avec l'idempotence |
| `message.timeout.ms` | 0 (infini) | un broker indisponible ne fait pas perdre de message ; la file locale se remplit puis le rejeu attend |
| `retry.backoff.ms` / `.max.ms` | 200 / 10 000 | reprises avec attente croissante |
| `reconnect.backoff.*` | 500 / 10 000 | reconnexion automatique |
| `linger.ms` | 50 | regroupement des messages pour le débit |
| `compression.type` | `lz4` | moins d'octets sur le réseau |

Au démarrage, le producteur attend que le broker réponde et que le topic existe (attente croissante plafonnée à 30 s) au lieu de planter. Sur `SIGTERM` (arrêt Docker), il vide ses envois en attente (`flush`) et sauvegarde sa position. Une erreur Kafka **fatale** arrête le processus : le conteneur (`restart: unless-stopped`) redémarre et reprend à l'état sauvegardé.

**Garantie de livraison : au moins une fois.** Après un crash, jusqu'à 10 s d'événements (l'intervalle entre deux sauvegardes d'état) sont rejoués. Ce n'est pas un défaut caché : le consommateur les dédoublonne (`trip_id`, `event_type`, `event_time`, chapitre 7).

### Choix de `REPLAY_SPEED`

Le seuil de l'énoncé (≥ 10 événements/s) s'entend en temps réel, y compris aux heures creuses. Le mode `python producer.py --analyze` calcule, pour chaque facteur d'accélération, le **débit minimal sur des fenêtres glissantes de 10 minutes réelles** du mois rejoué. Résultat sur le fichier de juillet 2025 : [À MESURER : sortie de `--analyze` ; facteur retenu = …, débit minimal = … ev/s, moyen = … ev/s, pic = … ev/s]. Plus le facteur est grand, plus le creux se relève mais plus le pic grimpe : le facteur retenu est le plus petit qui garde une marge de 20 % sur le seuil au creux.

### Mesures

| Mesure | Résultat | Fichier |
|---|---|---|
| Débit soutenu sur 10 min (vérifié par les offsets Kafdrop) | [À MESURER] | `docs/mesures/debit_producteur.md` |
| Messages par partition | [À MESURER] | `docs/mesures/charge_partitions.md` |

*Légende à placer sous chaque capture : « Fig. N – … (capture du AAAA-MM-JJ HH:MM, temps réel ; les horodatages d'événements sont en temps simulé) ».*

### Limites

Un seul producteur et un seul broker : aucune tolérance à la panne du broker (facteur de réplication 1). Messages en JSON texte, sans registre de schéma : le contrat est tenu par la documentation et par les tests, pas par le bus. La garantie « au moins une fois » repose sur le dédoublonnage du consommateur.
