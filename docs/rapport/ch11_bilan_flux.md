<!-- Fragment du chapitre 11 (Bilan critique) - partie « flux ». Auteur : Cherif Gorgui KITAL.
     [À MESURER] = à confirmer par une mesure avant de rendre. -->

## 11.x Bilan critique – le flux temps réel (Gorgui)

**Ce qui a bien fonctionné.** La séparation entre fonctions pures (construction des événements, parsing, nettoyage, écart, jointure pondérée) et entrées-sorties a permis de tester 28 comportements sans Kafka ni Iceberg. Le développement a fait apparaître trois défauts avant tout déploiement : un horodatage illisible faisait échouer toute la requête sous Spark 4 (mode ANSI, détecté par un test), la fin de chaque boucle de rejeu faisait chuter le débit à presque zéro (détectée par le mode `--analyze` du producteur), et comparer à « l'heure de la fin de fenêtre » aurait faussé l'écart quand la demande varie vite (corrigé par une référence pondérée). Des écritures idempotentes partout (MERGE, upsert Cassandra, puits Iceberg) rendent le redémarrage sans danger.

**Ce que nous n'avons pas pu vérifier avec des tests automatiques.** Les écritures réelles vers Iceberg et Cassandra et la lecture Kafka n'ont été validées que par des essais sur la plateforme, pas par pytest (leurs dépendances ne sont pas disponibles dans l'environnement de test). Un test d'intégration avec de vrais conteneurs reste à faire.

**Limites assumées.**
- *Rejeu, pas du vrai temps réel* : la ville « vit » x[À MESURER : REPLAY_SPEED] fois plus vite ; 10 minutes de watermark = [À MESURER] s réelles.
- *Moyenne contre médiane* (indicateur 5) : écart biaisé positivement.
- *Mode `update`* : une zone sans nouvel événement garde sa dernière ligne ; c'est au tableau de bord d'afficher 0.
- *Au moins une fois* côté producteur : le dédoublonnage en aval est indispensable.

### Que casse-t-il à 10 fois le volume ?

| Composant | Ce qui se passe à x10 | Pourquoi / ce qu'on ferait |
|---|---|---|
| **Broker unique** | plus aucune tolérance de panne ; débit et disque limités à une machine | plusieurs brokers (facteur de réplication 3, `min.insync.replicas=2`) |
| **3 partitions** | plafond de 3 tâches de lecture par requête, quel que soit le nombre de cœurs ; les partitions chaudes (aéroports, Midtown) saturent en premier | plus de partitions (le nombre se choisit avant d'avoir du volume : l'augmenter casse la correspondance clé → partition) ; clé composite ou salage des zones chaudes |
| **Taille de l'état** | l'état des fenêtres dépend du nombre de zones × fenêtres, **pas du volume** : il ne grossit presque pas. En revanche l'état de **dédoublonnage** est proportionnel au nombre d'événements par 10 min de watermark : il grossit x10 | dédoublonner plus tard (en MERGE seulement) ou réduire la watermark ; RocksDB comme magasin d'état si la mémoire devient limitante |
| **Petits fichiers Iceberg** | le nombre de fichiers dépend de la cadence des lots (toutes les 30 à 60 s), pas du volume : environ 1 440 à 2 880 validations par jour et par table, donc le problème est déjà là à x1 et s'aggrave avec le nombre de partitions de tables touchées ; les MERGE du gold produisent un instantané par lot | compactage planifié (`rewrite_data_files`), expiration des instantanés, lots plus espacés pour le bronze |
| **Producteur Python** | un seul processus : le débit est limité par le CPU d'un cœur (sérialisation JSON) [À MESURER : débit maximal du producteur sans pacing] | plusieurs producteurs sur des tranches de zones, ou un vrai connecteur d'ingestion |
| **Cluster Spark** | 1 cœur alloué au streaming : le temps de traitement d'un lot dépasse la cadence de 30 s | plus de cœurs, `maxOffsetsPerTrigger`, surveiller `processedRowsPerSecond` |
| **HDFS (checkpoints)** | un seul NameNode, réplication 1 sur une machine : un checkpoint perdu = rejeu depuis Kafka (rétention 24 h seulement) | réplication, rétention plus longue, sauvegarde des checkpoints |
| **Cassandra** | un nœud, TTL de 48 h : suffisant pour le « maintenant », mais pas pour le débit d'écriture x10 | plusieurs nœuds, écrire moins de fenêtres (pas plus grand) |

**À retenir.** À x10, ce qui casse en premier n'est pas le calcul des fenêtres (son état est borné par le nombre de zones) mais ce qui dépend du volume brut ou de la cadence : le broker unique, les 3 partitions, l'état de dédoublonnage et la prolifération de petits fichiers.
