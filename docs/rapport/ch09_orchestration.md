# 9. Orchestration

*Brouillon de Dieynaba SALL, décembre 2026. Les passages marqués **[à compléter]** attendent une
preuve (capture ou test) qui n'a pas encore été produite ; ils sont signalés sans être
présentés comme acquis.*

## 9.1 Rôle d'Airflow

Apache Airflow 2.10.5 (exécuteur local, base PostgreSQL) enchaîne les étapes du pipeline,
relance celles qui échouent, bloque la suite quand un contrôle qualité échoue et surveille le job
de streaming. Trois DAG sont livrés :

| DAG | Fréquence | Rôle | Rubrique du sujet |
|---|---|---|---|
| `datapulse_daily` | quotidienne | Ingestion conditionnelle, bronze, silver, gold, contrôles qualité, chargement de la restitution | Étape 7.1 et 7.2 |
| `supervision_streaming` | toutes les 5 minutes | Vérifie que le streaming écrit encore dans Cassandra | Étape 7.3 |
| `ingestion_tlc` | quotidienne | Ingestion seule (téléchargement, dépôt HDFS, contrôle des tailles), utile pour rejouer ou démontrer l'étape 1 | Étape 1 |

## 9.2 Le DAG quotidien

*Figure 9.1 : graphe du DAG `datapulse_daily`. Lecture : les tâches de gauche à droite suivent
l'ordre d'exécution ; la branche du haut télécharge, la branche du bas saute le téléchargement
quand le mois est déjà dans HDFS.* **[à compléter : capture du graphe Airflow, horodatée]**

```
resolve_month -> choose_ingest -+-> download -> load_to_hdfs -> check_loaded -+-> ingest_done
                                +-> skip_ingest -------------------------------+
-> init_lakehouse -> bronze_load -> bronze_to_silver -> silver_to_gold
-> quality_checks -> load_cassandra
```

1. `resolve_month` choisit le mois à traiter. Si ce mois n'a pas de fichier TLC dans le périmètre du
   batch (janvier à juin 2025), la tâche se saute et toute la suite avec elle.
2. `choose_ingest` regarde dans HDFS si le fichier du mois est déjà là. Si oui, le
   téléchargement (60 à 80 Mo) et le dépôt sont sautés, sauf si `force` vaut vrai.
3. `download`, `load_to_hdfs` et `check_loaded` appellent les scripts d'ingestion (chapitre 5), puis
   comparent la taille dans HDFS à celle du fichier téléchargé.
4. `init_lakehouse`, `bronze_load`, `bronze_to_silver` et `silver_to_gold` lancent les jobs
   PySpark par `spark-submit` en mode client, avec 768 Mo pour le pilote, 1 Go et 2 cœurs pour
   l'exécuteur : le streaming occupe déjà une partie du worker de 2 Go. Chaque job remplace la
   partition du mois, donc rejouer un mois ne crée pas de doublon (chapitre 6).
5. `quality_checks` lance les contrôles de la section 9.5. S'il échoue, `load_cassandra` ne démarre pas.
6. `load_cassandra` est pour l'instant un **emplacement vide** : le script de chargement du batch
   vers Cassandra n'existe pas encore sur la branche principale. **[à compléter quand il sera livré]**

## 9.3 Paramétrage par date et relance

Le DAG accepte deux paramètres, fournis au déclenchement :

| Paramètre | Rôle | Défaut |
|---|---|---|
| `month` | mois à traiter (`AAAA-MM`) | mois de la date d'exécution |
| `force` | retélécharger et redéposer dans HDFS | faux |

```
airflow dags trigger datapulse_daily --conf '{"month": "2025-03"}'
airflow dags trigger datapulse_daily --conf '{"month": "2025-03", "force": true}'
airflow dags trigger datapulse_daily -e 2025-03-15        # relance d'une date passée
```

Les exécutions quotidiennes d'aujourd'hui (décembre 2026) **sautent volontairement** : la TLC n'a
publié aucun fichier pour ces mois et le batch du projet porte sur janvier à juin 2025. Une
exécution simulée sur le 18 décembre 2026 se termine à l'état « succès » avec toutes les tâches
sautées, sans accès au réseau (simulation réalisée hors du cluster) **[à reproduire dans le conteneur Airflow avec `airflow dags test datapulse_daily 2026-12-18` et à capturer, avant de l'affirmer]**. La relance d'une date passée passe
par le mois qui contient cette date.

## 9.4 Gestion des échecs

| Mécanisme | Réglage | Raison |
|---|---|---|
| Reprises automatiques | 2 reprises, 5 minutes d'écart (3 reprises avec attente croissante pour l'ingestion seule) | Une panne réseau ou une surcharge de Spark est souvent passagère |
| Limite de durée | 45 minutes par job Spark | Éviter qu'un job bloqué occupe le worker |
| Contrôles qualité | **aucune reprise** | Une donnée fausse n'est pas un incident passager : on bloque et on regarde |
| Alerte | à l'échec définitif, une ligne d'erreur dans le journal avec le DAG, la tâche, la date et la tentative | Version minimale |
| Un seul run à la fois | `max_active_runs = 1`, `catchup = False` | Ne pas empiler des exécutions sur un worker de 2 Go |

**Limite : l'alerte n'est pas envoyée par courriel ni par webhook.** Elle ne s'écrit que dans le
journal. Une alerte réelle demande un serveur de courriel ou un webhook, à décider avec la personne
qui gère le déploiement.

Parce que chaque étape remplace sa partition, **relancer une tâche échouée est sans danger** :
c'est ce qui rend les reprises automatiques utilisables.

## 9.5 Contrôles qualité

Huit contrôles, écrits en SQL et exécutés par Spark sur le mois traité (`spark/quality/checks.py`).
Chacun compte les lignes fautives et réussit s'il en trouve zéro. Tous sont exécutés, même si un
premier échoue, puis le job se termine en erreur s'il y a eu au moins un échec.

| Famille | Contrôles |
|---|---|
| Unicité | `trip_key` unique dans `silver.yellow_trips` et dans `gold.fait_course` |
| Valeurs non nulles | colonnes obligatoires de la silver et du fait gold |
| Intégrité | chaque zone de départ et d'arrivée du fait existe dans `gold.dim_zone` |
| Fraîcheur | le mois contient des lignes et la table a été écrite il y a moins de 24 heures (lecture des instantanés Iceberg) |

Une requête qui ne peut pas s'exécuter compte comme un échec : un contrôle qui ne tourne pas ne doit
jamais passer pour réussi. **[à compléter : résultat d'une exécution réelle sur un mois ; les tests
automatiques actuels vérifient la logique, pas le SQL sur le cluster]**

## 9.6 Supervision du streaming

Le job de streaming écrit toutes les 30 secondes une ligne `streaming_indicators` dans la table
Cassandra `pipeline_heartbeat`, avec `written_at`, l'**horloge réelle** de l'écriture. Les fenêtres
sont, elles, en temps simulé : seule l'horloge réelle dit si le job est vivant.

Le DAG `supervision_streaming` lit cette ligne toutes les 5 minutes et échoue dans quatre cas :

| Cas | Message |
|---|---|
| Aucune ligne (le job n'a jamais écrit) | « aucune ligne dans pipeline_heartbeat » |
| Dernière écriture trop ancienne (plus de 5 min) | « dernière écriture il y a X min (seuil : 5 min) » |
| Horodatage dans le futur (plus de 2 min) | « written_at est dans le futur : vérifier le fuseau » |
| Cassandra injoignable | erreur de connexion, avec 2 reprises de 30 secondes |

Les trois premiers cas sont des échecs définitifs sans reprise : c'est l'alerte elle-même. Le
même code se lance en ligne de commande (`freshness.py`, code de sortie 0, 1 ou 2), ce qui permet
au script `verify.sh` d'afficher la fraîcheur de la restitution.

**[à compléter : captures des trois essais (absent, frais, périmé) sur une vraie Cassandra, puis
une exécution avec le vrai streaming]**

## 9.7 Exigences du sujet et où les trouver

| Exigence (étape 7) | Réalisation |
|---|---|
| DAG quotidien : ingestion, jobs Spark, contrôles qualité, chargement | `datapulse_daily` (le chargement est un emplacement vide) |
| Dépendances | chaîne explicite de la section 9.2 |
| Reprises automatiques | section 9.4 |
| Alertes en cas d'échec | rappel dans le journal (section 9.4, limite signalée) |
| Paramétrage par date, relance d'une date passée | paramètres `month` et `force`, option `-e` |
| Supervision du streaming | `supervision_streaming` (section 9.6) |

## 9.8 Ce qui est prouvé et ce qui ne l'est pas

| Prouvé | Preuve |
|---|---|
| DAG d'ingestion : saut d'un mois déjà chargé, rechargement forcé de janvier par WebHDFS depuis le conteneur Airflow | exécution du 14 décembre 2026 (captures dans `docs/captures/`) **[à compléter : captures]** |
| Structure des trois DAG, ordre des tâches, paramètres, reprises | tests automatiques (`tests/test_dag_*.py`) |
| Exécution quotidienne hors périmètre : tout saute | simulation hors cluster du 18 décembre 2026 **[à refaire dans le conteneur Airflow]** |

| Pas encore prouvé | Pourquoi |
|---|---|
| Chaîne complète d'un mois avec `spark-submit` | nécessite Spark, HDFS, Airflow et Cassandra ensemble ; à tester sur la machine du responsable de l'intégration |
| Mémoire des jobs batch à côté du streaming | à mesurer avec `docker stats` (chapitre 10) |
| Lecture réelle de `pipeline_heartbeat` | Cassandra a été arrêtée par manque de mémoire sur le poste de développement de l'autrice |
