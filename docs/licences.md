# Sources de données et licences (annexe D du rapport)

Dernière vérification : 15 décembre 2026.

## Données

| Source | Utilisation | Licence ou conditions | Remarque |
|---|---|---|---|
| NYC TLC Trip Record Data, **Yellow Taxi**, fichiers Parquet mensuels (janvier à juillet 2025) | Batch (janvier à juin) et rejeu Kafka (juillet) | Conditions d'utilisation de NYC.gov, <http://www1.nyc.gov/home/terms-of-use.page> (c'est la référence que donne le registre AWS des données ouvertes) | La TLC publie ces données et précise qu'elles ont été fournies par les prestataires technologiques des taxis, qu'elle ne les a pas créées et qu'elle ne garantit pas leur exactitude. Source à citer. |
| NYC TLC Taxi Zone Lookup (`taxi_zone_lookup.csv`, 265 lignes) | Référentiel des zones | Idem | |

Pages de référence :
- Données : <https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page>
- Guide de l'utilisateur : <https://www.nyc.gov/assets/tlc/downloads/pdf/trip_record_user_guide.pdf>
- Conditions d'utilisation du portail NYC OpenData : <https://www.nyc.gov/html/data/terms.html> (aucune garantie sur l'exhaustivité ni l'exactitude).

**À citer dans le rapport** : « NYC Taxi and Limousine Commission, TLC Trip Record Data, Yellow
Taxi, janvier à juillet 2025, consulté le 13 décembre 2026 ». Aucune licence ouverte de type
Creative Commons n'est indiquée par la source : nous reprenons donc la formule « conditions
d'utilisation de NYC.gov, source citée, sans garantie d'exactitude ».

## Données personnelles

Les enregistrements ne contiennent ni nom, ni identifiant de passager ou de chauffeur : T1 n'est
pas concerné par la pseudonymisation exigée pour T3 et T4 (confirmé par l'enseignante le
11 décembre 2026). Voir le chapitre 2 pour le constat et le rattachement à la loi sénégalaise
n° 2008-12.

## Logiciels (licences à vérifier une dernière fois avant le rendu)

| Logiciel | Licence (d'après notre connaissance, à vérifier) |
|---|---|
| Apache Hadoop (HDFS), Kafka, Spark, Iceberg, Airflow, Cassandra | Apache 2.0 |
| Kafdrop | Apache 2.0 |
| PostgreSQL | Licence PostgreSQL (libre, de type BSD) |
| Grafana | GNU AGPL v3 |
| Caddy | Apache 2.0 |
| Plugin Cassandra de Grafana (`hadesarchitect-cassandra-datasource`) | À vérifier sur son dépôt avant de le citer |

**Code extérieur réutilisé** : toute réutilisation doit être citée (exigence du sujet). Aucune à
signaler à ce jour pour les scripts de Dieynaba ; les autres membres complètent leurs lignes.
