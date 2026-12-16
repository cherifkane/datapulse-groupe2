# 2. Données

*Brouillon de Dieynaba SALL, 15 décembre 2026. Les chiffres viennent des exécutions réelles du
13 décembre 2026 (`data/raw/manifest.json`, `docs/data_profile.md`, listes HDFS dans
`docs/captures/`). Les passages marqués **[à compléter]** dépendent d'un autre membre.*

## 2.1 Sources et licences

| Source | Type | Volume mesuré | Licence |
|---|---|---|---|
| NYC TLC, Yellow Taxi Trip Records, janvier à juin 2025 (Parquet) | Batch | 24 083 384 courses, 408,2 Mo (408 199 712 octets) | Conditions d'utilisation de NYC.gov, source citée |
| NYC TLC, Taxi Zone Lookup | Référentiel | 265 lignes, 12 331 octets | Idem |
| NYC TLC, Yellow Taxi, juillet 2025 (Parquet) | Rejeu Kafka | 3 898 963 courses, 66,9 Mo | Idem |

Le détail des licences et les liens sont dans `docs/licences.md` (annexe D). La TLC précise que
les données ont été fournies par les prestataires technologiques des taxis et qu'elle n'en
garantit pas l'exactitude.

**Volume.** Le batch compte 24,1 millions de courses : le critère de 5 millions
d'enregistrements du sujet est atteint avec un facteur de près de 5. La fiche de cadrage
estimait 18 à 20 millions ; la mesure à la réception est plus élevée.

| Mois | Courses | Taille (Mo) |
|---|---:|---:|
| 2025-01 | 3 475 226 | 59,2 |
| 2025-02 | 3 577 543 | 60,3 |
| 2025-03 | 4 145 257 | 70,0 |
| 2025-04 | 3 970 553 | 67,4 |
| 2025-05 | 4 591 845 | 77,8 |
| 2025-06 | 4 322 960 | 73,5 |
| **Total** | **24 083 384** | **408,2** |

*Lecture : le volume mensuel croît de janvier à mai ; la taille des fichiers suit le nombre de courses.*

## 2.2 Schéma

Les six fichiers batch ont **les mêmes 20 colonnes, avec les mêmes types** : `VendorID` (int32),
`tpep_pickup_datetime` et `tpep_dropoff_datetime` (timestamp), `passenger_count` (int64),
`trip_distance` (double), `RatecodeID` (int64), `store_and_fwd_flag` (texte), `PULocationID` et
`DOLocationID` (int32), `payment_type` (int64), huit colonnes de montants (double) dont
`total_amount`, `congestion_surcharge`, `Airport_fee` et `cbd_congestion_fee`.
Une seule colonne est en majuscules (`Airport_fee`) : les noms sont normalisés en minuscules dès
la zone silver.

## 2.3 Qualité observée

Mesures par `ingestion/profile_tlc.py` sur les six mois (24 083 384 lignes).

**Valeurs manquantes.** Cinq colonnes (`passenger_count`, `RatecodeID`, `store_and_fwd_flag`,
`congestion_surcharge`, `Airport_fee`) ont entre 15,5 % (janvier) et 28,1 % (juin) de valeurs
manquantes, avec **exactement le même pourcentage chaque mois pour les cinq**, ce qui laisse
penser que ce sont les mêmes lignes. Ces colonnes ne servent à aucun de nos huit indicateurs :
les lignes concernées ne sont donc pas rejetées.

**Anomalies.**

| Anomalie | Lignes | Part du batch |
|---|---:|---:|
| Tarif (`fare_amount`) négatif | 1 323 048 | 5,49 % |
| Distance nulle ou négative | 661 842 | 2,75 % |
| Montant total négatif | 446 311 | 1,85 % |
| Durée de 1 à 59 s | 258 281 | 1,07 % |
| Durée nulle | 196 326 | 0,82 % |
| Zone d'arrivée 264 ou 265 (inconnue) | 153 951 | 0,64 % |
| Zone de départ 264 ou 265 (inconnue) | 54 664 | 0,23 % |
| Durée de plus de 6 h | 7 581 | 0,03 % |
| Distance de plus de 100 miles | 1 488 | 0,01 % |
| Durée négative | 793 | moins de 0,01 % |
| Prise en charge hors du mois du fichier | 137 | moins de 0,01 % |
| Doublons exacts (6 colonnes clés) | 9 | moins de 0,01 % |

*Lecture : une même ligne peut cumuler plusieurs anomalies ; les parts ne s'additionnent donc pas.*

Faits à signaler : le fichier de mars contient une prise en charge datée de **2007** et celui de
mai une datée de **2009** ; les durées nulles passent de 1 927 en janvier à 68 352 en juin ; aucune
zone n'est absente de la table des 265 zones (les codes 264 et 265 y figurent comme « Unknown » et
« N/A »). Les règles de nettoyage et la quarantaine sont décrites au chapitre 7.

## 2.4 Flux

Le flux rejoue **juillet 2025** (3 898 963 courses, soit environ 7,8 millions d'événements à
raison de deux par course : prise en charge et dépose), mois distinct du batch. À vitesse réelle,
cela représente environ **2,9 événements par seconde** (7 797 926 événements sur 31 jours) ; le
facteur d'accélération permet d'atteindre le seuil de 10 événements par seconde **mesurés sur
l'horloge murale**. **[à compléter avec Gorgui : débit mesuré, facteur retenu, renvoi vers
`docs/mesures/debit_producteur.md`]**

## 2.5 Données personnelles

Les fichiers ne contiennent aucun nom ni identifiant de passager ou de chauffeur : la TLC ne
collecte pas d'information sur les passagers. La pseudonymisation exigée pour T3 et T4 ne
s'applique donc pas à T1, ce que l'enseignante a confirmé le 11 décembre 2026. Les seules données
rattachables à un lieu sont des zones de 265 secteurs, non des adresses. **[à compléter : phrase
de rattachement à la loi sénégalaise n° 2008-12, à valider avec le groupe]**
