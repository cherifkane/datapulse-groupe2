-- L3 (J4) : entretien des tables. Le streaming écrit des micro-lots : il produit
-- beaucoup de petits fichiers. À exécuter hors des pics, jamais pendant les démonstrations.

-- Voir la taille moyenne des fichiers d'une table (petits fichiers = pénalisant) :
SELECT COUNT(*) AS fichiers, ROUND(AVG(file_size_in_bytes)/1024/1024, 2) AS mo_moyen
FROM gold.fait_course.files;

-- Compaction (réécrit les petits fichiers en fichiers d'environ 128 Mo) :
CALL system.rewrite_data_files(table => 'gold.indicateurs_temps_reel',
                               options => map('target-file-size-bytes', '134217728'));

-- Nettoyage des anciens instantanés : ATTENTION, cela supprime le time travel au-delà
-- de la date donnée. Conserver au moins les 2 instantanés utilisés dans les démonstrations.
-- CALL system.expire_snapshots(table => 'gold.indicateurs_temps_reel',
--                              older_than => TIMESTAMP '2026-12-01 00:00:00', retain_last => 5);
