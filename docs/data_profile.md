# Profilage des données Yellow Taxi (D2-3)

Fichiers analysés : 6 mois (2025-01 à 2025-06) ; table des zones : 265 lignes. Généré par `ingestion/profile_tlc.py`.

## 1. Volumes

| Mois | Lignes | Taille (Mo) | Première prise en charge | Dernière prise en charge |
|---|---:|---:|---|---|
| 2025-01 | 3 475 226 | 59.2 | 2024-12-31 20:47:55 | 2025-02-01 00:00:44 |
| 2025-02 | 3 577 543 | 60.3 | 2025-01-31 22:22:53 | 2025-03-01 00:06:32 |
| 2025-03 | 4 145 257 | 70.0 | 2007-12-05 18:45:00 | 2025-04-01 00:00:17 |
| 2025-04 | 3 970 553 | 67.4 | 2025-03-31 23:45:01 | 2025-05-01 00:48:13 |
| 2025-05 | 4 591 845 | 77.8 | 2009-01-01 00:20:39 | 2025-06-01 00:04:31 |
| 2025-06 | 4 322 960 | 73.5 | 2025-05-31 22:34:26 | 2025-06-30 23:59:59 |
| **Total** | **24 083 384** | **408.2** | | |

## 2. Schéma

Colonnes du premier mois : `VendorID` (int32), `tpep_pickup_datetime` (timestamp[us]), `tpep_dropoff_datetime` (timestamp[us]), `passenger_count` (int64), `trip_distance` (double), `RatecodeID` (int64), `store_and_fwd_flag` (large_string), `PULocationID` (int32), `DOLocationID` (int32), `payment_type` (int64), `fare_amount` (double), `extra` (double), `mta_tax` (double), `tip_amount` (double), `tolls_amount` (double), `improvement_surcharge` (double), `total_amount` (double), `congestion_surcharge` (double), `Airport_fee` (double), `cbd_congestion_fee` (double).

- Colonnes absentes de certains mois : aucune.
- Colonnes dont le type change : aucune.
- Même colonne écrite avec une casse différente : aucune.
  → à normaliser en minuscules dès la zone silver.

## 3. Valeurs manquantes (colonnes concernées uniquement)

| Colonne | 2025-01 | 2025-02 | 2025-03 | 2025-04 | 2025-05 | 2025-06 |
|---|---:|---:|---:|---:|---:|---:|
| `Airport_fee` | 15,54 % | 22,56 % | 22,11 % | 18,78 % | 26,05 % | 28,06 % |
| `RatecodeID` | 15,54 % | 22,56 % | 22,11 % | 18,78 % | 26,05 % | 28,06 % |
| `congestion_surcharge` | 15,54 % | 22,56 % | 22,11 % | 18,78 % | 26,05 % | 28,06 % |
| `passenger_count` | 15,54 % | 22,56 % | 22,11 % | 18,78 % | 26,05 % | 28,06 % |
| `store_and_fwd_flag` | 15,54 % | 22,56 % | 22,11 % | 18,78 % | 26,05 % | 28,06 % |

## 4. Anomalies (lignes concernées, par mois)

| Anomalie | 2025-01 | 2025-02 | 2025-03 | 2025-04 | 2025-05 | 2025-06 | Total |
|---|---:|---:|---:|---:|---:|---:|---:|
| durée négative (dépose avant prise en charge) | 124 | 93 | 81 | 163 | 101 | 231 | **793** (0,00 %) |
| durée nulle | 1 927 | 5 071 | 22 199 | 34 606 | 64 171 | 68 352 | **196 326** (0,82 %) |
| durée de 1 à 59 s | 38 060 | 35 077 | 43 216 | 44 105 | 49 726 | 48 097 | **258 281** (1,07 %) |
| durée de plus de 6 h | 1 203 | 1 133 | 1 373 | 1 384 | 1 313 | 1 175 | **7 581** (0,03 %) |
| prise en charge hors du mois du fichier | 22 | 31 | 33 | 7 | 24 | 20 | **137** (0,00 %) |
| tarif (fare_amount) négatif | 144 118 | 182 655 | 208 724 | 186 720 | 325 266 | 275 565 | **1 323 048** (5,49 %) |
| montant total négatif | 63 037 | 55 179 | 68 686 | 72 608 | 112 544 | 74 257 | **446 311** (1,85 %) |
| distance nulle ou négative | 90 893 | 99 771 | 103 722 | 91 439 | 141 121 | 134 896 | **661 842** (2,75 %) |
| distance de plus de 100 miles | 162 | 172 | 214 | 306 | 370 | 264 | **1 488** (0,01 %) |
| zone de départ absente de la table des zones | 0 | 0 | 0 | 0 | 0 | 0 | **0** (0,00 %) |
| zone de départ 264 ou 265 (Unknown / N/A) | 9 521 | 8 635 | 9 235 | 8 991 | 9 687 | 8 595 | **54 664** (0,23 %) |
| zone d'arrivée absente de la table des zones | 0 | 0 | 0 | 0 | 0 | 0 | **0** (0,00 %) |
| zone d'arrivée 264 ou 265 (Unknown / N/A) | 24 062 | 21 285 | 24 190 | 24 892 | 30 290 | 29 232 | **153 951** (0,64 %) |
| doublons exacts (sur 6 colonnes clés) | 1 | 0 | 2 | 2 | 2 | 2 | **9** (0,00 %) |

## 5. Règles silver proposées

Ordre conseillé pour la quarantaine (une ligne rejetée reçoit le premier motif qui la touche) :

1. doublons exacts (sur 6 colonnes clés) : 9 lignes (0,00 %).
2. prise en charge hors du mois du fichier : 137 lignes (0,00 %).
3. durée négative (dépose avant prise en charge) : 793 lignes (0,00 %).
4. durée nulle : 196 326 lignes (0,82 %).
5. durée de 1 à 59 s : 258 281 lignes (1,07 %).
6. durée de plus de 6 h : 7 581 lignes (0,03 %).
7. montant total négatif : 446 311 lignes (1,85 %).
8. distance nulle ou négative : 661 842 lignes (2,75 %).
9. zone de départ absente de la table des zones : 0 lignes (0,00 %).
10. zone d'arrivée absente de la table des zones : 0 lignes (0,00 %).

Les seuils (60 s, 6 h, 100 miles) sont des propositions à valider avec Mouslimatou.
