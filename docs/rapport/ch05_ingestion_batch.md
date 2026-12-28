<!-- Fragment du chapitre 5 (Ingestion) - partie batch. Auteure : Dieynaba SALL.
     Les marques [à compléter] attendent une preuve qui n'est pas encore produite. -->

## 5.x Ingestion batch : téléchargement et dépôt dans HDFS

### Rôle et choix de l'outil

L'étape 1 du sujet demande un téléchargement automatisé (pas de copie manuelle), un dépôt des fichiers
bruts dans HDFS sans transformation, sous une arborescence datée, puis un chargement dans la zone
bronze d'Iceberg (chapitre 6), le tout **idempotent**.

Nous avons choisi **Python**, lancé depuis Airflow, plutôt que Pentaho Data Integration. Les sources
sont des fichiers statiques servis par HTTP (un Parquet par mois et un CSV de 265 lignes), et
l'ingestion ne les transforme pas : il n'y a ni jointure ni nettoyage à dessiner dans un ETL
graphique. Pentaho aurait ajouté un moteur à installer et à configurer dans l'image Airflow, pour
une opération réduite à un téléchargement et à une copie. Le code Python, lui, se teste
automatiquement (`pytest`) et se relance par tâche Airflow.

### Étape 1 : téléchargement (`ingestion/download_tlc.py`)

Le script récupère, pour chaque mois demandé, `yellow_tripdata_AAAA-MM.parquet`, ainsi que
`taxi_zone_lookup.csv`, depuis le site de la TLC (conditions d'utilisation et licence : annexe D).

| Garantie | Mise en œuvre |
|---|---|
| Pas de fichier partiel | Écriture dans un fichier `.part`, renommé seulement après vérification |
| Fichier valide | Parquet lisible, non vide, avec au moins une ligne ; CSV avec au moins une ligne |
| Pannes réseau | 4 tentatives, attente croissante, délai de 120 s par tentative |
| Idempotence | Un fichier déjà présent et valide n'est pas retéléchargé ; un fichier corrompu l'est |
| Traçabilité | `manifest.json` : adresse, taille, nombre de lignes et empreinte SHA-256 de chaque fichier |

L'empreinte est calculée localement : elle détecte une altération ultérieure du fichier, pas une
erreur à la source.

**Résultat mesuré (exécution réelle du 13 décembre 2026)** : 8 fichiers (janvier à juillet 2025 et
la table des zones), 475 Mo, dont **24 083 384 courses pour le batch** de janvier à juin
(détail par mois au chapitre 2). Quatre tests automatiques couvrent le téléchargement, la deuxième
exécution sans retéléchargement, le fichier corrompu et le mois introuvable.

### Étape 2 : dépôt dans HDFS (`ingestion/load_to_hdfs.py`)

**Arborescence.** Le dossier `date=` porte le **premier jour du mois des données**, et non la date
du jour du chargement, de sorte que relancer le même mois retombe sur la même partition :

```
/datalake/bronze/yellow_trips/date=2025-03-01/yellow_tripdata_2025-03.parquet
/datalake/bronze/taxi_zones/date=2025-01-01/taxi_zone_lookup.csv
```

La table des zones est un référentiel unique : sa partition est fixe (`2025-01-01`). Une première
version prenait la date du jour, ce qui aurait créé une nouvelle copie à chaque exécution du DAG ;
la remarque est venue du responsable de l'intégration et le défaut est corrigé.

**Remplacement atomique d'une partition.** Pour chaque dépôt, le script :

1. écrit le fichier dans un dossier temporaire (`/datalake/bronze/_tmp/…`) ;
2. compare les tailles dans HDFS à celles des fichiers locaux ;
3. supprime l'ancienne partition, puis renomme le dossier temporaire à sa place ;
4. contrôle une dernière fois le contenu de la partition.

Si la vérification de l'étape 2 échoue, l'ancienne partition reste **intacte** et le dossier
temporaire est supprimé. Le mois de juillet est refusé : il sert au rejeu Kafka et ne doit pas
entrer dans le bronze du batch.

**Deux moteurs d'accès à HDFS.** Depuis la machine d'un développeur, le script passe par
`docker compose exec namenode hdfs dfs` ; depuis un conteneur du réseau Docker (Airflow), il passe par
l'API REST **WebHDFS** (`http://namenode:9870`), car un conteneur ne peut pas lancer `docker exec`. Le
DataNode n'expose aucun port : l'écriture WebHDFS en deux temps (le NameNode renvoie l'adresse du
DataNode, puis le fichier lui est envoyé) ne marche donc que depuis l'intérieur du réseau.

**Réglages HDFS utiles ici** : réplication 1 (un seul DataNode ; une réplication supérieure ne
protégerait rien), taille de bloc de 128 Mio (valeur par défaut, `dfs.blocksize`). Chaque fichier
mensuel pèse de 56 à 74 Mio : **un seul bloc par fichier**, sans fragmentation.

### Preuves

| Vérification | Résultat | Preuve |
|---|---|---|
| Deuxième dépôt de mars 2025 | Listes de fichiers et tailles identiques avant et après | `docs/captures/d2-2_idempotence.txt` (13 décembre 2026, 17 h 37) |
| Chargement des 6 mois | 6 partitions, **408 199 712 octets** (389,3 Mio), réplication 1 | `docs/captures/d2-2_bronze_complet.txt` |
| Dépôt par WebHDFS depuis le conteneur Airflow | Mois de janvier retéléchargé et déposé, fichier de 59 158 238 octets | exécution du DAG du 14 décembre 2026 **[à compléter : captures de la grille et des journaux]** |
| Tests automatiques | 6 tests du dépôt (moteur factice et faux serveur WebHDFS) | `tests/test_load_to_hdfs.py` |

### Idempotence à trois niveaux

| Niveau | Ce qui est rejoué sans effet |
|---|---|
| Téléchargement | Un fichier valide déjà présent est conservé |
| Dépôt HDFS | La partition du mois est remplacée, jamais complétée |
| DAG Airflow | Un mois déjà présent dans HDFS saute le téléchargement et le dépôt, sauf si `force` vaut vrai (chapitre 9) |

### Limites

- Le téléchargement est séquentiel, un mois après l'autre : suffisant pour 6 fichiers de 60 à 80 Mo,
  à paralléliser pour un historique beaucoup plus long.
- La table des zones n'a pas de version côté HDFS : si la TLC la modifiait, la partition fixe serait
  réécrite sans conserver l'ancienne.
- Le dossier vide `/datalake/bronze/_tmp` subsiste : sans effet, les lecteurs Hadoop ignorent les
  noms commençant par un tiret bas.
