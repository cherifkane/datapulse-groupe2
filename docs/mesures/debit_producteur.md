# Débit du producteur (G2-2)

Conditions : REPLAY_SPEED = ____ ; durée de la mesure : ____ min (>= 10) ; plateforme : ____ ;
flux + streaming en marche : oui / non ; `docker stats` : ____.

Sortie de `measure_rate.py` (à coller) :

| Mesure | Valeur |
|---|---|
| Période | |
| Débit moyen | |
| Débit min / max (10 s) | |
| Débit moyen minimal sur 10 min glissantes | |
| Seuil de 10 ev/s tenu en continu | |

Vérification indépendante par les offsets (Kafdrop, page du topic `trips`) :

| Instant (réel) | Offset total (somme des 3 partitions) |
|---|---|
| t0 = ____ | |
| t0 + 10 min | |
| Écart / 600 s = ____ ev/s | |

Les deux méthodes doivent concorder (le producteur compte les livraisons, Kafdrop compte les offsets).
Capture : `docs/captures/ch05/AAAAMMJJ-HHMM_kafdrop_offsets.png`
