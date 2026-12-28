# État, durée des lots et mémoire du streaming (G3-4 / S3 J1)

Source : lignes `[PROGRESS]` du journal (`docker logs streaming | grep PROGRESS`) et `docker stats`.
Le streaming et le producteur tournent depuis ____ h (>= 2 h, objectif de stabilisation S3 J1).

| Requête | Lignes d'état (stable) | Mémoire d'état | Durée d'un lot (ms) | Lignes/s traitées |
|---|---|---|---|---|
| ind1_ind4 (pas 5 min) | | | | |
| ind2 | | | | |
| ind3_ind5 | | | | |

Comparaison du pas de l'indicateur 1 (variable `IND1_SLIDE`, relancer avec un **nouveau checkpoint**) :

| Pas | Lignes d'état | Durée d'un lot |
|---|---|---|
| 5 min (retenu) | | |
| 1 min | | |

`docker stats` (producer, streaming, spark-worker) au début et après 2 h : ____ -> ____ (la mémoire ne doit pas croître : sinon fuite).
