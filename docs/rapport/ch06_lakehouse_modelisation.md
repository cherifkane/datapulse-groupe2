# 6. Lakehouse et modélisation (brouillon — Mouslimatou)

> Les valeurs entre crochets `[À MESURER]` sont à remplacer par les chiffres réels et leurs
> conditions (volume, ressources). Aucune performance n'est affirmée sans mesure.

## 6.1 Zones et tables

Le lakehouse suit trois zones Iceberg dans un catalogue JDBC (PostgreSQL), entrepôt sur HDFS.

| Zone | Table | Rôle | Partitionnement |
|---|---|---|---|
| bronze | `yellow_trips_raw` | courses telles que reçues (+ `_source_file`, `_ingest_date`) | identité sur `_ingest_date` (1 partition par mois) |
| bronze | `taxi_zones_raw` | référentiel des 265 zones | aucun (petite table) |
| silver | `yellow_trips` | courses typées, dédoublonnées, nettoyées | `days(pickup_ts)` |
| silver | `trip_quarantine` | courses rejetées + `motif_rejet` | identité sur `source_month` |
| silver | `regles_rapport` | lignes conservées après chaque règle | aucun |
| gold | `fait_course`, `dim_temps`, `dim_zone`, `dim_paiement` | schéma en étoile | fait : `days(pickup_ts)` ; dimensions : aucun |
| gold | `ref_historique_demande`, `ref_duree_mediane_zone` | références du streaming | aucun |
| gold | `agg_profil_demande`, `agg_top_zones_mois`, `agg_vitesse_zone_heure` | indicateurs batch 6, 7, 8 | aucun |

**Pourquoi Iceberg plutôt que du Parquet seul.** (1) *ACID* : un rechargement de mois est un seul
instantané atomique ; un lecteur concurrent (le streaming lit les tables `ref_*`) ne voit jamais un
état à moitié écrit. (2) *Time travel* : relire la table telle qu'elle était (§6.4). (3) *Évolution de
schéma* sans réécrire les fichiers (§6.4). (4) *Partitionnement caché* : on filtre sur `pickup_ts`,
Iceberg déduit les partitions `days()`.

## 6.2 Schéma en étoile

Fait `gold.fait_course` (une ligne par course conservée) : clés `id_temps_depart`, `id_zone_depart`,
`id_zone_arrivee`, `id_paiement` ; mesures `duree_s`, `distance_mi`, `montant_total`, `tarif_base`,
`pourboire`, `vitesse_mph`, `passagers`. Dimensions :

* `dim_temps` : une ligne par heure (`id_temps` = AAAAMMJJHH), avec jour ISO, nom du jour, week-end, mois ;
* `dim_zone` : arrondissement, zone, zone de service (issus de la table des zones, « N/A » → « Inconnu ») ;
* `dim_paiement` : sept libellés du dictionnaire TLC.

`dim_zone` joue deux rôles (zone de départ et d'arrivée) : le fait porte deux clés vers la même dimension.
Le job échoue s'il reste une clé orpheline (`count_orphans`), et un test vérifie que ce contrôle détecte
bien un orphelin quand la dimension est incomplète. [FIGURE : schéma en étoile]

## 6.3 Choix de partitionnement (à justifier, point exigé par l'énoncé)

* `days(pickup_ts)` pour silver et fait : les requêtes analytiques et le chargement filtrent par date ;
  ≈ 3,3 M courses/mois, soit ≈ 110 000 lignes par jour : des fichiers de taille raisonnable. `hours()`
  produirait ≈ 4 600 partitions et des petits fichiers ; `months()` rendrait les remplacements de mois
  plus gros. Le partitionnement étant caché, on pourra changer de granularité sans réécrire le passé.
* Identité sur `_ingest_date` en bronze : la partition **est** l'unité de rechargement (D1) ; remplacer
  un mois = remplacer une partition.
* Aucune partition pour les petites tables (≤ 265 lignes, ou ≈ 44 000 pour `ref_historique_demande`).
* Facteur de réplication HDFS 1 et taille de bloc [À MESURER / justifier] : profil léger imposé par l'hébergement.

## 6.4 Démonstrations Iceberg (L3-2) — preuves à capturer avec l'heure

1. **Time travel** : `SELECT … FROM gold.fait_course.snapshots` liste un instantané par chargement de mois ;
   `VERSION AS OF <id du 1er>` renvoie [À MESURER] lignes, contre [À MESURER] pour l'état courant.
2. **Évolution de schéma** : `ALTER TABLE gold.fait_course ADD COLUMN pourboire_pct DOUBLE`. Le nombre de
   fichiers de données (`…files`) reste [À MESURER : identique] : seule la métadonnée change ; les anciennes
   lignes voient la colonne vide. Les jobs suivants la remplissent (`io_utils.align_to_table`).

Script : `spark/batch/iceberg_demo.py` (échoue si une preuve manque) ; SQL : `sql/iceberg_demos.sql`.
Limite à signaler : après l'`ALTER`, un `VERSION AS OF` ancien lit le schéma **de son époque** (sans la colonne).

## 6.5 Entretien des tables

Le streaming écrit un micro-lot par déclenchement, donc de nombreux petits fichiers dans trois tables :
`bronze.trip_events_raw`, `silver.trip_events` et `gold.indicateurs_temps_reel`. Les tables batch, elles,
reçoivent un seul gros chargement par mois et ne sont pas concernées.

Démarche (`sql/maintenance.sql`) : (1) mesurer le nombre de fichiers et leur taille moyenne via la table
système `…files` de chaque table ; (2) compacter avec `rewrite_data_files` (cible 128 Mo) seulement si la taille
moyenne est très inférieure à 1 Mo ; (3) mesurer de nouveau et consigner l'avant / après.
Résultat : [À MESURER : fichiers et taille moyenne avant / après, par table ; décision de compaction].

Précautions : la compaction crée un nouvel instantané mais les anciens fichiers restent référencés par les
anciens instantanés, donc aucune place n'est libérée tant que `expire_snapshots` n'est pas lancé.
`expire_snapshots` n'est jamais lancé sur `gold.fait_course`, pour conserver le time travel démontré en 6.4.
La partition `days()` des tables du flux limite déjà la portée d'une compaction à un jour de données.
