-- L3-5 : requêtes de vérification de GRADING.md (résultats attendus entre crochets).
-- Exécution :  beeline -u jdbc:hive2://<thrift>:10000 -f sql/verify_queries.sql

-- 1. Tables de la zone gold  [dim_temps, dim_zone, dim_paiement, fait_course, ref_*, agg_*]
SHOW TABLES IN g2_gold;

-- 2. Courses dans l'étoile  [≈ 18 à 20 millions pour janvier à juin 2025 ; valeur exacte à consigner]
SELECT COUNT(*) FROM g2_gold.fait_course;

-- 3. Au moins 2 instantanés  [>= 2 lignes]
SELECT snapshot_id, committed_at, operation FROM g2_gold.fait_course.snapshots ORDER BY committed_at;

-- 4. Time travel : lecture du TOUT PREMIER instantané  [nombre inférieur ou égal à celui de 2]
--    Spark SQL n'accepte pas de sous-requête dans VERSION AS OF : copier le plus ancien
--    snapshot_id de la requête 3, ou utiliser TIMESTAMP AS OF.
-- SELECT COUNT(*) FROM g2_gold.fait_course VERSION AS OF <id>;

-- 5. Aucune clé orpheline  [0]
SELECT COUNT(*) AS orphelins
FROM g2_gold.fait_course f
LEFT ANTI JOIN g2_gold.dim_zone z ON z.id_zone = f.id_zone_depart;

-- 6. Conservation des lignes  [bronze = silver + quarantaine]
SELECT (SELECT COUNT(*) FROM g2_bronze.yellow_trips_raw) AS bronze,
       (SELECT COUNT(*) FROM g2_silver.yellow_trips)     AS silver,
       (SELECT COUNT(*) FROM g2_silver.trip_quarantine)  AS quarantaine;

-- 7. Références disponibles pour le flux  [263 zones x 7 jours x 24 h = 44 184 lignes]
SELECT COUNT(*) FROM g2_gold.ref_historique_demande;
