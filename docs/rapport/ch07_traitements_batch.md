# 7. Traitements — partie batch et comparaison MapReduce / Spark (brouillon — Mouslimatou)

(La partie streaming de ce chapitre est rédigée par Gorgui.)

## 7.1 Jobs batch (PySpark)

| Job | Lit | Écrit | Idempotence |
|---|---|---|---|
| `bronze_load.py` | Parquet mensuel et CSV des zones dans HDFS | `bronze.yellow_trips_raw`, `bronze.taxi_zones_raw` | remplacement de la partition du mois en un instantané |
| `bronze_to_silver.py` | bronze du mois | `silver.yellow_trips`, `silver.trip_quarantine`, `silver.regles_rapport` | remplacement par mois ; échec si bronze ≠ silver + quarantaine |
| `silver_to_gold.py` | silver | étoile, `ref_*`, `agg_*` | fait remplacé par mois ; références recalculées en entier |

La logique est dans `transforms.py` (fonctions pures, sans entrée-sortie), ce qui permet de la tester sans cluster.
Un fichier mensuel est lu seul, car les mois diffèrent par la casse des colonnes, le type de `passenger_count`
et la présence de `cbd_congestion_fee` ; `NaN` est converti en `NULL` (sinon `CAST(NaN AS INT)` vaut 0).

## 7.2 Règles de qualité et quarantaine

Chaque course reçoit le motif de la **première** règle violée, dans cet ordre ; les doublons sont détectés en
dernier, parmi les courses déjà valides (clé `trip_key` = SHA-256 de 13 champs de la course).

| # | Motif | Condition de rejet | % conservé après la règle |
|---|---|---|---|
| 1 | `horodatage_manquant` | prise en charge ou dépose absente | [À MESURER] |
| 2 | `duree_nulle_ou_negative` | durée ≤ 0 | [À MESURER] |
| 3 | `duree_trop_courte` | 0 < durée < 60 s | [À MESURER] |
| 4 | `duree_trop_longue` | durée > 6 h | [À MESURER] |
| 5 | `date_hors_mois` | prise en charge hors du mois du fichier | [À MESURER] |
| 6–8 | `zone_depart_inconnue`, `zone_arrivee_inconnue`, `zone_depart_hors_nyc` | zone absente de la table TLC ; départ en 264/265 | [À MESURER] |
| 9 | `montant_manquant_ou_negatif` | total ou tarif absent ou négatif | [À MESURER] |
| 10 | `distance_invalide` | distance absente, négative ou > 100 mi | [À MESURER] |
| 11 | `vitesse_aberrante` | > 100 mph | [À MESURER] |
| 12 | `doublon` | même `trip_key` déjà conservée | [À MESURER] |

Valeurs manquantes : frais optionnels NULL → 0 ; `ratecode` → 99 ; `payment_type` NULL ou hors 0–6 → 5 ;
`passenger_count` laissé NULL (on n'invente pas une valeur). Les seuils viennent du profilage
(`docs/data_profile.md`) [À CONFIRMER]. [FIGURE : lignes conservées après chaque règle, sur 100 courses brutes ;
source `silver.regles_rapport`.] [CAPTURE : contenu de la quarantaine par motif — requête Q7.]

**Pseudonymisation.** Les données T1 ne contiennent aucun identifiant de personne (la TLC ne collecte pas
d'information sur les passagers) ; aucun hachage n'est nécessaire (validé par l'enseignante).

## 7.3 Requêtes analytiques commentées

Huit requêtes dans `sql/queries.sql` (top zones, carte de chaleur, vitesse jours ouvrés/week-end, durée médiane
et pourboire par arrondissement, évolution mensuelle, références, qualité, trajets lents), exécutées par le
Spark Thrift Server. [CAPTURES horodatées + commentaire de chaque résultat.]

## 7.4 Comparaison MapReduce / Spark

Indicateur : courses par créneau (jour ISO × heure). Mêmes données (CSV exporté de silver), mêmes ressources.
Lignes de code : **37** (MapReduce Python) contre **22** (Spark). Temps : voir le tableau de
`mapreduce/RESULTATS.md` [À MESURER : 3 répétitions, médiane, conditions]. Analyse : [À RÉDIGER d'après les mesures].
Les deux résultats sont identiques (`diff` dans `benchmark.sh`, et test `test_mapreduce_egal_spark`).

## 7.5 Tests

Tests `pytest` (Spark local, sans Docker, `make test`) : un test par règle de quarantaine, premier motif
gagnant, doublons, conservation des lignes, imputations, schémas de mois différents, calendrier `dim_temps`,
jour ISO, absence de clés orphelines (et détection d'un orphelin), moyenne historique **avec zéros**, médiane,
top 10, vitesse pondérée, équivalence MapReduce / Spark, chaîne Parquet → gold, et compte rendu des captures
(`run_sql.py`). Ils sont lancés à chaque pull request par GitHub Actions (Java 17, Python 3.11).
[CAPTURE : sortie verte de `pytest tests/` et de la CI, avec l'heure.]

## 7.6 Exécution complète et rejeu

`spark/batch/run_pipeline.sh` charge les six mois (bronze, silver, étoile), puis calcule les références et les
indicateurs une fois sur tout l'historique. Chaque étape est chronométrée dans `docs/mesures/pipeline_temps.csv`
et les lignes de chaque zone du lakehouse sont consignées dans `docs/mesures/lignes_par_zone.json`.
Chaque job remplace atomiquement la partition de son mois : relancer un mois donne le même nombre de lignes.
Résultat : [À MESURER : durée par étape, lignes bronze / silver / quarantaine / gold, valeur de
`SHUFFLE_PARTITIONS` retenue et conditions : 1 worker, 2 cœurs, 1 Go par exécuteur].
