# Plan d'assemblage du rapport

Rapport PDF de **25 à 36 pages hors annexes**, selon le canevas de la section 8 du sujet. Chaque
membre écrit ses chapitres en fragments `docs/rapport/chNN_<sujet>.md` ; Dieynaba assemble.
Règles de forme : figures numérotées avec une phrase de lecture, captures horodatées, code limité
aux extraits utiles, toute performance accompagnée de la mesure et des conditions.

*Propriétaires proposés d'après les rôles de la fiche de cadrage, à corriger par le groupe.
État vérifié le 15 décembre 2026 dans les branches du dépôt (certains fragments ne sont pas
encore fusionnés sur `dev`).*

| Ch. | Titre | Pages repères | Rubriques | Propriétaire(s) | Fragment | État |
|---|---|---:|---|---|---|---|
| – | Page de garde, résumé | 1,5 | R12 | Dieynaba | | à faire |
| 1 | Contexte et objectifs | 2 | R12 | Dieynaba | `ch01_contexte.md` | à faire |
| 2 | Données | 3 | R2, R3, R12 | Dieynaba | `ch02_donnees.md` | brouillon (cette PR) |
| 3 | Architecture | 3 | R1 | Mouhamad | | à faire |
| 4 | Choix technologiques | 3 | R1 | Mouhamad (restitution), Dieynaba (visualisation) | `ch04_matrice_visualisation.md` | matrice visualisation provisoire |
| 5 | Ingestion | 3 | R2, R3 | Dieynaba (batch), Gorgui (Kafka) | `ch05_kafka.md` (Gorgui) ; batch : `ch05_ingestion_batch.md` | Kafka : brouillon (branche `docs/gorgui-flux`) ; batch : à faire |
| 6 | Lakehouse et modélisation | 4 | R4 | Mouslimatou | `ch06_lakehouse_modelisation.md` | brouillon (branche `feat/mouslimatou-lakehouse`) |
| 7 | Traitements | 5 | R5, R6 | Mouslimatou (batch), Gorgui (streaming) | `ch07_traitements_batch.md`, `ch07_streaming.md` | brouillons dans deux branches : à fusionner en un seul chapitre |
| 8 | Restitution et visualisation | 3 | R7, R9 | Mouhamad (modèle NoSQL), Dieynaba (tableau de bord) | | à faire, dépend de la preuve de concept Grafana |
| 9 | Orchestration | 2 | R8 | Dieynaba | `ch09_orchestration.md` | à faire (DAG d'ingestion en PR) |
| 10 | Déploiement | 3 | R10 | Mouhamad | | à faire |
| 11 | Bilan critique | 2 | R12 | Tous | `ch11_bilan_flux.md` (Gorgui) | une contribution, à compléter |
| 12 | Organisation | 1 | R13 | Dieynaba | | à faire en fin de projet (tableau signé) |
| Annexes | A confidentielle (identifiants), B extraits de code, C sortie de `verify.sh`, D bibliographie et licences, E usage de l'IA | libre | R10, R12 | A : Mouhamad ; D : Dieynaba (`docs/licences.md`) ; E : tous (`docs/ia_log.md`) | | D : brouillon (cette PR) |

## Échéances proposées pour l'assemblage

| Date | Étape |
|---|---|
| 17 décembre | Chaque membre pousse ses fragments (même incomplets). |
| 18 décembre | Dieynaba assemble une première version et compte les pages. |
| 19 décembre | Relecture croisée, captures horodatées, figures numérotées. |
| 20 décembre | Export `BigData_G2_T1_Rapport.pdf`, tableau des rôles signé. |

*À confronter à la date de rendu réelle et au plan v1.1 du groupe.*

## Points de vigilance

- Un fragment sans chiffre mesuré ou sans condition de mesure perd des points (R12).
- Les chapitres 6, 7 et 11 existent déjà en plusieurs fragments : harmoniser le style et supprimer
  les doublons avant l'assemblage.
- L'annexe E se construit à partir de `docs/ia_log.md` : **chacun y ajoute ses lignes au fur et à
  mesure**. Un usage non déclaré est traité comme du plagiat.
