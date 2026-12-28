-- L2-7 : requêtes analytiques commentées (Spark SQL / Spark Thrift Server).
-- Toutes portent sur la zone gold. Jour ISO : 1 = lundi ... 7 = dimanche.

-- Q1. Les 10 zones de départ les plus demandées sur six mois.
--     Répond à la question métier 3 (où se concentre la demande ?).
SELECT z.zone, z.arrondissement, COUNT(*) AS nb_courses
FROM g2_gold.fait_course f
JOIN g2_gold.dim_zone z ON z.id_zone = f.id_zone_depart
GROUP BY z.zone, z.arrondissement
ORDER BY nb_courses DESC
LIMIT 10;

-- Q2. Carte de chaleur du réseau : courses par jour de semaine x heure (indicateur 6, version SQL).
--     La jointure sur dim_temps évite de recalculer jour et heure à partir de l'horodatage.
SELECT t.jour_semaine, t.nom_jour_semaine, t.heure, COUNT(*) AS nb_courses
FROM g2_gold.fait_course f
JOIN g2_gold.dim_temps t ON t.id_temps = f.id_temps_depart
GROUP BY t.jour_semaine, t.nom_jour_semaine, t.heure
ORDER BY t.jour_semaine, t.heure;

-- Q3. Congestion : vitesse moyenne pondérée (distance totale / temps total) par heure,
--     jours ouvrés contre week-end. Une vitesse basse signale la congestion (question 2).
SELECT t.est_weekend, t.heure,
       ROUND(SUM(f.distance_mi) / (SUM(f.duree_s) / 3600.0), 2) AS vitesse_mph,
       COUNT(*) AS nb_courses
FROM g2_gold.fait_course f
JOIN g2_gold.dim_temps t ON t.id_temps = f.id_temps_depart
WHERE f.distance_mi > 0 AND f.duree_s > 0
GROUP BY t.est_weekend, t.heure
ORDER BY t.est_weekend, t.heure;

-- Q4. Durée médiane et pourboire moyen par arrondissement de départ.
--     percentile_approx : médiane approchée, scalable (erreur relative bornée).
SELECT z.arrondissement,
       percentile_approx(f.duree_s, 0.5) AS duree_mediane_s,
       ROUND(AVG(f.pourboire), 2)        AS pourboire_moyen,
       COUNT(*)                          AS nb_courses
FROM g2_gold.fait_course f
JOIN g2_gold.dim_zone z ON z.id_zone = f.id_zone_depart
GROUP BY z.arrondissement
ORDER BY nb_courses DESC;

-- Q5. Évolution mensuelle : volume, montant moyen et part de paiements par carte.
--     (Le pourboire n'est enregistré que pour les paiements par carte : on le montre.)
SELECT f.source_month AS mois,
       COUNT(*)                                   AS nb_courses,
       ROUND(AVG(f.montant_total), 2)             AS montant_moyen,
       ROUND(100.0 * SUM(CASE WHEN p.libelle = 'Carte bancaire' THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct_carte
FROM g2_gold.fait_course f
JOIN g2_gold.dim_paiement p ON p.id_paiement = f.id_paiement
GROUP BY f.source_month
ORDER BY mois;

-- Q6. Créneaux les plus chargés du lundi matin, par zone (référence historique du flux).
--     Montre l'usage de la table de référence : moyenne par heure, jours vides compris.
SELECT r.zone_id, z.zone, r.heure, ROUND(r.moyenne_courses, 1) AS moyenne_courses
FROM g2_gold.ref_historique_demande r
JOIN g2_gold.dim_zone z ON z.id_zone = r.zone_id
WHERE r.jour_semaine = 1 AND r.heure BETWEEN 7 AND 9
ORDER BY r.moyenne_courses DESC
LIMIT 15;

-- Q7. Qualité des données : nombre de courses rejetées par motif (zone silver).
SELECT motif_rejet, COUNT(*) AS nb_rejets,
       ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_des_rejets
FROM g2_silver.trip_quarantine
GROUP BY motif_rejet
ORDER BY nb_rejets DESC;

-- Q8. Trajets longs : durée réelle contre durée médiane de la zone de départ (rapport 2x).
SELECT f.id_zone_depart, z.zone, COUNT(*) AS nb_courses_lentes
FROM g2_gold.fait_course f
JOIN g2_gold.ref_duree_mediane_zone m ON m.zone_id = f.id_zone_depart
JOIN g2_gold.dim_zone z ON z.id_zone = f.id_zone_depart
WHERE f.duree_s > 2 * m.duree_mediane_s
GROUP BY f.id_zone_depart, z.zone
ORDER BY nb_courses_lentes DESC
LIMIT 10;
