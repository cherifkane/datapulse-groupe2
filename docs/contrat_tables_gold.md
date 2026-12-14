# Contrat des tables produites par Mouslimatou (à lire par Gorgui et Mouhamad)

Heures : heure locale de New York, jamais convertie. **Toute session Spark** (batch, streaming,
tests) doit fixer `spark.sql.session.timeZone = UTC` (voir `spark/batch/session.py`) : les
horodatages stockés sont alors exactement ceux de la TLC.

**Jour de la semaine : ISO, 1 = lundi … 7 = dimanche.** Les fonctions Spark `dayofweek()` (1 = dimanche)
et `date_format(..., 'u')` n'ont PAS cette convention. Côté streaming, utiliser :
`((F.dayofweek(c) + 5) % 7) + 1` (identique à `transforms.iso_dow`). Une erreur ici décale toute
la comparaison flux / historique d'un jour.

## Lues par le streaming (Gorgui)

| Table | Clé de jointure | Colonnes utiles |
|---|---|---|
| `gold.ref_historique_demande` | `pu_location_id`, `jour_semaine`, `heure` | `moyenne_courses` (jours sans course comptés à 0), `ecart_type_courses`, `nb_jours` |
| `gold.ref_duree_mediane_zone` | `pu_location_id` | `mediane_duree_s`, `nb_courses` |

* 263 zones de départ (les zones 264 « Unknown » et 265 « N/A » en sont exclues) × 7 jours × 24 h
  = **44 184 lignes**, zéros compris : une zone calme existe avec `moyenne_courses = 0`, elle n'est pas absente.
* Granularité : moyenne **par heure d'horloge**. L'indicateur 1 (60 min glissantes) se compare à la
  ligne `(jour_semaine, heure)` de la **fin de fenêtre** : approximation à signaler dans le rapport.
* Écart en % : `(courses - moyenne_courses) / moyenne_courses` ; si `moyenne_courses = 0`, ne pas diviser
  (afficher NULL).
* Rechargées en entier à chaque exécution de `silver_to_gold.py` (remplacement atomique : le streaming
  voit l'ancien ou le nouveau contenu, jamais un mélange).

## Lues par `serving/load_batch.py` (Mouhamad), colonnes alignées sur les clés Cassandra

| Table | Clé Cassandra | Colonnes |
|---|---|---|
| `gold.agg_profil_demande` | partition `zone_id`, tri `(jour_semaine, heure)` | `moyenne_courses`, `total_courses`, `nb_jours` ; **`zone_id = 0` = réseau entier** (carte de chaleur) |
| `gold.agg_top_zones_mois` | partition `mois`, tri `rang` | `zone_id`, `zone`, `arrondissement`, `nb_courses` (top 10 par mois) |
| `gold.agg_vitesse_zone_heure` | partition `zone_id`, tri `heure` | `vitesse_moyenne_mph` (distance totale / temps total), `nb_courses` |

## Choix de nettoyage qui touchent les autres (à connaître)

* Zones de départ 264/265 rejetées en silver (`zone_depart_hors_nyc`) : pas de demande par zone sans zone.
* `payment_type` hors 0..6 ramené à 5 (inconnu) ; frais optionnels NULL → 0.
* Seuils (`RuleConfig`) : durée 60 s à 6 h, distance ≤ 100 mi, vitesse ≤ 100 mph. **À confirmer avec
  `docs/data_profile.md` de Dieynaba** ; changer un seuil ne demande qu'une modification de `RuleConfig`.
