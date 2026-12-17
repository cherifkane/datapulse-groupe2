# Matrice de décision : outil de visualisation (D2-5)

> **État : version provisoire du 15 décembre 2026, avant la preuve de concept.**
> Les cellules marquées « à confirmer » seront remplies après le test Grafana + Cassandra
> (section 5). Si le test contredit la matrice, on la corrige : le sujet retire les points de
> justification quand l'implémentation contredit la matrice.

## 1. Besoin

- 8 indicateurs à afficher, dont au moins une vue rafraîchie toutes les 60 secondes ou moins.
- Les données viennent de la base de restitution Cassandra (tables `demand_zone_current`,
  `duration_zone_current`, `network_rate`, `demand_heatmap`, `top_zones_month`,
  `speed_zone_hour`, `pipeline_heartbeat`, d'après le schéma v1.1 ; correspondance exacte avec
  les indicateurs à confirmer avec Mouhamad).
- Libellés « (temps simulé) » et panneau de fraîcheur réelle (`written_at`).
- Compte `correcteur` en lecture seule, accès par un seul point d'entrée HTTPS (Caddy), sous
  le chemin `/dashboard`.
- Un seul outil de visualisation dans le profil léger (budget mémoire : environ 0,5 Go, à mesurer
  avec `docker stats`).

## 2. Options comparées

| Option | Pourquoi elle est comparée |
|---|---|
| **Grafana** | Outil de tableaux de bord temps réel ; plugin communautaire pour Cassandra. |
| **Metabase** | Interface simple ; cité dans le sujet pour le profil léger. |
| **Apache Superset** | Outil complet de visualisation ; cité dans le sujet. |

Kibana n'est pas retenu dans la comparaison : il ne lit qu'Elasticsearch. Si le repli
Elasticsearch devait être activé, cette matrice serait refaite avec Kibana et Grafana.

## 3. Critères et pondérations

Notes de 1 (mauvais) à 5 (excellent). Le total est la somme des notes multipliées par le poids,
divisée par 100 : il est donc sur 5.

| Critère | Poids | Ce qu'on regarde |
|---|---:|---|
| Adéquation aux requêtes | 30 % | Peut-il lire nos tables Cassandra et dessiner séries, jauges, tableaux, carte de chaleur ? |
| Latence | 25 % | Rafraîchissement automatique à 60 s ou moins, délai entre une écriture et l'affichage. |
| Empreinte mémoire | 20 % | Place prise dans le budget de 11 Go du profil léger. |
| Maîtrise par l'équipe | 15 % | Temps pour être autonome. **Note à valider par le groupe.** |
| Scalabilité | 10 % | Tenue avec plus d'utilisateurs ou de données (poids faible : un seul nœud, un correcteur). |

## 4. Notes

| Critère (poids) | Grafana | Metabase | Superset |
|---|:---:|:---:|:---:|
| Adéquation aux requêtes (30) | **4** | 3 | 3 |
| Latence (25) | **5** | 3 | 3 |
| Empreinte mémoire (20) | **5** | 3 | 2 |
| Maîtrise par l'équipe (15) | 3 | **4** | 2 |
| Scalabilité (10) | 4 | 3 | **4** |
| **Total sur 5** | **4,30** | **3,15** | **2,75** |

### Justification des notes

**Adéquation aux requêtes**
- *Grafana (4)* : un plugin communautaire, `hadesarchitect-cassandra-datasource` (version 3.3.0),
  existe sur le catalogue Grafana ; il annonce la prise en charge de Cassandra 3.x à 5.x et de
  Grafana 7.4 à 12.x. Il est conçu pour des séries temporelles : le premier champ du `SELECT`
  doit identifier la source (par exemple la zone), et les bornes de temps passent par les
  variables `$__timeFrom` et `$__timeTo`. Un panneau « dernière valeur par zone » reste à
  valider (point 5.3). Ce n'est pas un connecteur officiel, d'où 4 et non 5.
- *Metabase (3)* : aucun connecteur Cassandra, ni officiel ni parmi les connecteurs
  communautaires que nous avons trouvés. Il propose en revanche un connecteur officiel Spark SQL :
  il pourrait lire nos tables Iceberg par le Thrift Server, mais pas la table Cassandra qui sert
  au rafraîchissement à 60 s.
- *Superset (3)* : pas de connecteur Cassandra dans sa liste de bases prises en charge. Il
  documente Spark SQL (par PyHive) et Elasticsearch ; tout autre moteur dépend d'un pilote
  SQLAlchemy.

**Latence**
- *Grafana (5)* : interrogation directe de Cassandra, intervalle de rafraîchissement réglable
  au niveau du tableau de bord. **À confirmer** : intervalle minimal autorisé et temps de réponse
  mesuré.
- *Metabase, Superset (3)* : via Spark SQL, les requêtes passent par le Thrift Server, plus lent
  qu'une lecture par clé dans Cassandra. **À confirmer** par un essai.

**Empreinte mémoire**
- *Grafana (5)* : estimation de la fiche, environ 0,5 Go. **À mesurer** avec `docker stats`
  après la preuve de concept.
- *Metabase (3)* : application Java, annoncée environ 0,5 Go dans le profil léger du sujet ;
  **à mesurer**, la consommation réelle d'une JVM dépasse souvent l'estimation.
- *Superset (2)* : application Python avec base de métadonnées, et en général un cache ou des
  tâches asynchrones ; plus lourd pour un budget de 11 Go déjà serré (Spark, Kafka, HDFS,
  Cassandra, Airflow). **À mesurer.**

**Maîtrise par l'équipe**
- Notes **provisoires** : Metabase a la réputation d'être le plus simple pour un débutant ;
  Grafana demande d'apprendre ses panneaux et variables ; Superset est le plus riche et le plus
  long à configurer. À remplacer par l'avis réel des quatre membres.

**Scalabilité**
- Poids faible dans notre cas. Superset est conçu pour des déploiements plus grands ; Grafana
  tient bien la charge de lecture ; Metabase est un peu en retrait au-delà de quelques
  utilisateurs.

## 5. Preuve de concept Grafana + Cassandra

À réaliser avec Mouhamad (Grafana n'est pas encore dans le `docker-compose.yml` : seule la
variable `GRAFANA_ADMIN_PASSWORD` existe dans `.env.example`).

1. Ajouter le service Grafana, avec le plugin `hadesarchitect-cassandra-datasource`, une limite
   mémoire, et un point d'accès sous `/dashboard`.
2. Déclarer la source de données Cassandra (hôte `cassandra`, port 9042).
3. Tester trois panneaux :
   - une série temporelle (`network_rate`) ;
   - un tableau « dernière valeur par zone », **sans filtre de temps** : les fenêtres sont en temps
     simulé, donc un sélecteur « dernière heure » risque d'afficher du vide ;
   - un panneau de fraîcheur lisant `pipeline_heartbeat`.
4. Régler le rafraîchissement à 30 s, puis mesurer la mémoire avec `docker stats`.
5. Créer un compte `correcteur` avec le rôle « Viewer » (lecture seule).

| À remplir après le test | Résultat |
|---|---|
| Date et auteur du test | |
| Plugin installé sans réglage supplémentaire ? | |
| Panneau série temporelle | |
| Panneau « dernière valeur par zone » | |
| Rafraîchissement minimal obtenu | |
| Mémoire mesurée (`docker stats`) | |
| Fonctionnement sous `/dashboard` derrière Caddy | |
| Capture d'écran (horodatée) | |

## 6. Décision

**Grafana est retenu**, sous réserve du résultat de la section 5. Il obtient le meilleur total
(4,30 sur 5) grâce à la lecture directe de Cassandra, à la latence et à la légèreté. Sa faiblesse
est la maîtrise de l'équipe, à compenser par la préparation en S2.

**Repli** : si le plugin échoue, on passe à Elasticsearch + Grafana (source native), et cette
matrice, ainsi que celle de la base de restitution, sont mises à jour avec la date et la cause.

## 7. Sources consultées (15 décembre 2026)

- Plugin Apache Cassandra pour Grafana (hadesarchitect) : catalogue Grafana, fiche et journal
  des versions, <https://grafana.com/grafana/plugins/hadesarchitect-cassandra-datasource/>
- Dépôt du plugin : <https://github.com/HadesArchitect/GrafanaCassandraDatasource>
- Sources de données de Metabase : <https://www.metabase.com/datasources/>
- Bases de données prises en charge par Superset :
  <https://superset.apache.org/docs/databases/>
