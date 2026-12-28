-- L3 (J4) : entretien des tables. Le streaming écrit des micro-lots : il produit
-- beaucoup de petits fichiers. À exécuter hors des pics, jamais pendant les démonstrations.

-- Voir la taille moyenne des fichiers d'une table (petits fichiers = pénalisant) :
SELECT COUNT(*) AS fichiers, ROUND(AVG(file_size_in_bytes)/1024/1024, 2) AS mo_moyen
FROM g2_gold.fait_course.files;

-- Compaction (réécrit les petits fichiers en fichiers d'environ 128 Mo) :
CALL system.rewrite_data_files(table => 'g2_gold.indicateurs_temps_reel',
                               options => map('target-file-size-bytes', '134217728'));

-- Nettoyage des anciens instantanés : ATTENTION, cela supprime le time travel au-delà
-- de la date donnée. Conserver au moins les 2 instantanés utilisés dans les démonstrations.
-- CALL system.expire_snapshots(table => 'g2_gold.indicateurs_temps_reel',
--                              older_than => TIMESTAMP '2026-12-01 00:00:00', retain_last => 5);

-- ---------------------------------------------------------------------------------------
-- Tables écrites par le streaming (Gorgui) : un micro-lot par déclenchement => beaucoup de
-- petits fichiers. Mesurer d'abord, compacter seulement si la taille moyenne est faible.
-- (Lancer ces requêtes avec run_sql.py pour obtenir une capture horodatée.)

SELECT 'g2_bronze.trip_events_raw' AS table_iceberg, COUNT(*) AS fichiers,
       ROUND(AVG(file_size_in_bytes)/1024, 1) AS ko_moyen
FROM g2_bronze.trip_events_raw.files
UNION ALL
SELECT 'g2_silver.trip_events', COUNT(*), ROUND(AVG(file_size_in_bytes)/1024, 1)
FROM g2_silver.trip_events.files
UNION ALL
SELECT 'g2_gold.indicateurs_temps_reel', COUNT(*), ROUND(AVG(file_size_in_bytes)/1024, 1)
FROM g2_gold.indicateurs_temps_reel.files;

-- Si ko_moyen est bien inférieur à 1 024 (1 Mo) : compacter, une table à la fois, hors des
-- pics, puis relancer la requête ci-dessus pour consigner l'avant / après.
-- CALL system.rewrite_data_files(table => 'g2_bronze.trip_events_raw',
--                                options => map('target-file-size-bytes', '134217728'));
-- CALL system.rewrite_data_files(table => 'g2_silver.trip_events',
--                                options => map('target-file-size-bytes', '134217728'));
-- Après compaction, les anciens fichiers restent référencés par les anciens instantanés :
-- l'espace n'est libéré qu'après expire_snapshots (voir l'avertissement plus haut).
