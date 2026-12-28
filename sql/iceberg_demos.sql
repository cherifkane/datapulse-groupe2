-- L3-2 : démonstrations Iceberg sur g2_gold.fait_course (Spark SQL). Capturer chaque étape avec l'heure.
-- Version scriptée et vérifiée automatiquement : spark/batch/iceberg_demo.py

-- 1. TIME TRAVEL ----------------------------------------------------------------------
--    Chaque chargement mensuel produit un instantané (snapshot) : au moins 2 après 2 mois.
SELECT snapshot_id, committed_at, operation, summary['added-records'] AS lignes_ajoutees
FROM g2_gold.fait_course.snapshots ORDER BY committed_at;

SELECT * FROM g2_gold.fait_course.history;

--    Lecture d'un ancien instantané (remplacer <id> par un snapshot_id de la requête ci-dessus).
SELECT COUNT(*) AS lignes_maintenant FROM g2_gold.fait_course;
SELECT COUNT(*) AS lignes_a_l_epoque FROM g2_gold.fait_course VERSION AS OF <id>;
--    Variante par date (remplacer par un instant postérieur au 1er instantané).
SELECT COUNT(*) FROM g2_gold.fait_course TIMESTAMP AS OF '2026-12-12 12:00:00';

-- 2. ÉVOLUTION DE SCHÉMA -------------------------------------------------------------
--    Nombre de fichiers de données AVANT (à noter) :
SELECT COUNT(*) AS fichiers_avant FROM g2_gold.fait_course.files;

ALTER TABLE g2_gold.fait_course ADD COLUMN pourboire_pct DOUBLE;  -- opération de métadonnées seule

SELECT COUNT(*) AS fichiers_apres FROM g2_gold.fait_course.files;  -- identique : aucune réécriture
SELECT trip_key, pourboire, pourboire_pct FROM g2_gold.fait_course LIMIT 5;  -- NULL pour les anciennes lignes
--    Les chargements suivants (silver_to_gold.py) remplissent la nouvelle colonne :
--    io_utils.align_to_table l'ajoute automatiquement au DataFrame.

-- 3. Retour arrière possible (ne pas exécuter pendant la correction) :
-- CALL system.rollback_to_snapshot('g2_gold.fait_course', <id>);
