# Comparaison MapReduce / Spark (L2-8, L3-3)

**Indicateur calculé deux fois** : nombre de courses par créneau (jour ISO × heure) sur les
courses conservées de janvier à juin 2025, base de l'indicateur 6 (profil de demande).
Les deux moteurs lisent **le même CSV** dans HDFS (`export_csv.py`), car Hadoop Streaming ne lit
pas Parquet/Iceberg. Le résultat doit être identique : `benchmark.sh` le vérifie avec `diff`
(et `tests/test_mapreduce.py` le vérifie sur un jeu de test).

## Lignes de code (mesurées avec `./loc.sh` : sans commentaires, lignes vides ni docstrings)

| Moteur | Fichiers | Lignes de code |
|---|---|---|
| Hadoop Streaming (Python) | `mapper.py` (18) + `reducer.py` (19) | **37** |
| Spark (PySpark) | `spark_compare.py` | **22** |

Remarque d'honnêteté : les 22 lignes de Spark comprennent l'analyse des arguments et la lecture
du CSV ; le calcul lui-même tient en 4 lignes (`groupBy` / `count`), contre 37 pour MapReduce,
qui doit écrire la logique de clé, le tri implicite et l'agrégation à la main.

## Temps d'exécution — À REMPLIR après `./mapreduce/benchmark.sh 3`

Conditions à consigner : volume du CSV (`hdfs dfs -du -h`), nombre de lignes, ressources
(2 OCPU / 12 Go, 1 worker Spark à 2 Go, 1 DataNode), aucun autre job actif.

| Répétition | MapReduce (s) | Spark (s) |
|---|---|---|
| 1 | _à mesurer_ | _à mesurer_ |
| 2 | _à mesurer_ | _à mesurer_ |
| 3 | _à mesurer_ | _à mesurer_ |
| **Médiane** | _à mesurer_ | _à mesurer_ |
| Rapport MapReduce / Spark | _à calculer_ | |

Source brute : `mapreduce/mesures/timings.csv` (+ journaux `mr_run_*.log`, `spark_run_*.log`).

## Analyse (à compléter avec les chiffres ; pistes à vérifier, pas à affirmer sans mesure)

- **Démarrage** : un job MapReduce lance une JVM par tâche et passe par le planificateur YARN/local
  à chaque étape ; Spark réutilise ses exécuteurs. Comparer le temps sur un petit fichier
  (quasi uniquement du démarrage) et sur les six mois.
- **Mapper Python** : la ligne est analysée en Python pur (`mapper.py`), ce qui coûte plus cher
  que les fonctions natives JVM de Spark (`hour`, `dayofweek`). Mesurer séparément si besoin.
- **Combiner** : `reducer.py` sert aussi de combiner, ce qui réduit le shuffle de ~N lignes à
  ≤ 168 clés par mapper. Relever le compteur « Combine output records » du job.
- **Disque contre mémoire** : MapReduce écrit les sorties intermédiaires sur disque ; Spark garde
  le shuffle en mémoire tant que possible.
- **Limite de l'expérience** : le calcul est une seule agrégation ; l'écart se creuse sur des
  enchaînements de plusieurs étapes (chaque étape MapReduce relit le disque).
