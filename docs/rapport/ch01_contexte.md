# 1. Contexte et objectifs

*Brouillon de Dieynaba SALL, décembre 2026, d'après la fiche de cadrage corrigée du 11 décembre 2026.
Les fenêtres des indicateurs 1 à 3 viennent du chapitre 7 (streaming) ; à vérifier au moment de
l'assemblage si elles ont changé.*

## 1.1 Le problème

DataPulse est une plateforme d'observation qui croise un **historique volumineux**, traité en batch,
avec un **flux d'événements en continu**, traité en temps réel, pour publier des indicateurs
consultables en ligne. Notre thème est T1 : la mobilité urbaine, à partir des courses des taxis
jaunes de New York (NYC Taxi and Limousine Commission, Yellow Taxi Trip Records).

**Utilisateur visé.** Un exploitant de flotte de taxis new-yorkais.

**Décision à éclairer.** Où repositionner les véhicules, et quelles zones sont congestionnées en ce
moment.

**Périmètre.** Les taxis jaunes et les 265 zones de la TLC. Hors périmètre : les taxis verts, les
véhicules de transport avec chauffeur (FHV), la tarification et la prévision de la demande.

## 1.2 Les trois questions métier

1. **Demande.** Dans quelles zones la demande de la dernière heure (en temps simulé) est-elle
   anormalement haute ou basse par rapport à la normale, c'est-à-dire à la même heure et au même jour
   de la semaine ?
2. **Congestion.** Dans quelles zones les courses durent-elles plus longtemps que d'habitude ? Une
   durée anormale est un signal de congestion.
3. **Structure de la demande.** Quels créneaux (heure par jour de la semaine) et quelles zones
   concentrent la demande ?

## 1.3 Les huit indicateurs

Trois indicateurs sont calculés en temps réel, deux croisent le flux et l'historique, trois
proviennent du batch, ce qui répond aux exigences du sujet (au moins huit indicateurs, dont trois en
temps réel et deux croisés).

| N° | Indicateur | Type | Source | Question |
|---|---|---|---|---|
| 1 | Courses démarrées sur les 60 dernières minutes (temps simulé), par zone de départ | Temps réel | Flux | Q1 |
| 2 | Courses par minute sur tout le réseau (fenêtre glissante de 5 minutes, pas d'une minute) | Temps réel | Flux | Q1 |
| 3 | Durée moyenne des courses terminées, par zone de départ, sur 15 minutes | Temps réel | Flux | Q2 |
| 4 | Indicateur 1 comparé à la moyenne historique de la même heure et du même jour de la semaine (écart en %), par zone | Croisé | Flux et historique | Q1 |
| 5 | Durée moyenne en direct comparée à la médiane historique, par zone de départ (affiché à partir de 10 courses dans la fenêtre) | Croisé | Flux et historique | Q2 |
| 6 | Profil de demande moyen par heure et par jour de la semaine (carte de chaleur) | Batch | Historique | Q3 |
| 7 | Dix premières zones de départ, par mois | Batch | Historique et zones | Q3 |
| 8 | Vitesse moyenne par zone et par heure (distance divisée par durée), indicateur de congestion | Batch | Historique | Q2 |

*Lecture : les indicateurs 1 à 5 répondent aux questions 1 et 2 en direct ; les indicateurs 6 à 8
donnent le contexte historique de la question 3 et la référence de la question 2.*

L'indicateur 6 est calculé deux fois, avec Hadoop MapReduce (Hadoop Streaming en Python) puis avec
Spark, pour la comparaison de performance demandée par le sujet (chapitre 7).

**Précaution de lecture, indicateur 5.** Il compare une moyenne en direct à une médiane historique :
comme les durées de course sont asymétriques, l'écart est légèrement positif même en situation
normale. Il faut le lire comme une variation, pas comme une valeur absolue. Pour limiter le bruit
dans les petites zones, il n'est affiché qu'à partir de 10 courses dans la fenêtre.

## 1.4 Une notion à connaître : le temps simulé

Le flux est un **rejeu accéléré** d'un mois de courses réelles (juillet 2025), pour tenir le débit
imposé par le sujet (au moins 10 événements par seconde mesurés sur l'horloge murale). Les fenêtres
de calcul portent donc sur l'**heure de la course** (temps simulé), pas sur l'heure réelle, et sont
comparables à l'historique. Les libellés du tableau de bord le disent explicitement (« 60 dernières
minutes (temps simulé) »). La fraîcheur de la plateforme, elle, se mesure en **temps réel** avec
l'horodatage d'écriture (chapitres 8 et 9).

## 1.5 Organisation du rapport

Le chapitre 2 présente les données, le chapitre 3 l'architecture et le chapitre 4 les choix
technologiques. Les chapitres 5 à 9 décrivent l'ingestion, le lakehouse, les traitements, la
restitution et l'orchestration, le chapitre 10 le déploiement, le chapitre 11 le bilan critique et le
chapitre 12 l'organisation du groupe.
