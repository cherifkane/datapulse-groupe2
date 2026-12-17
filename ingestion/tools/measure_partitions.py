#!/usr/bin/env python3
"""
measure_partitions.py - Répartition de la charge entre les partitions du topic (G3-2).

    python measure_partitions.py --bootstrap localhost:9092 --topic trips

Compare le nombre de messages de chaque partition (offset de fin - offset de début).
La clé = zone de départ ; quelques zones (aéroports, Midtown) sont beaucoup plus
actives : la répartition n'est donc pas uniforme. Le script chiffre le déséquilibre
(part de chaque partition, rapport max/min) pour la section « charge par partition » du rapport.
"""
import argparse

from confluent_kafka import Consumer, TopicPartition


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--topic", default="trips")
    a = ap.parse_args()
    c = Consumer({"bootstrap.servers": a.bootstrap, "group.id": "measure-partitions", "enable.auto.commit": False})
    md = c.list_topics(a.topic, timeout=10).topics[a.topic]
    counts = {}
    for p in sorted(md.partitions):
        lo, hi = c.get_watermark_offsets(TopicPartition(a.topic, p), timeout=10)
        counts[p] = hi - lo
    c.close()
    total = sum(counts.values())
    print("| Partition | Messages | Part |\n|---|---|---|")
    for p, n in counts.items():
        print(f"| {p} | {n:,} | {100 * n / total:.1f} % |")
    lo, hi = min(counts.values()), max(counts.values())
    print(f"\nTotal : {total:,} messages ; rapport max/min = {hi / max(lo, 1):.2f} ; "
          f"écart à l'idéal ({100 / len(counts):.1f} %) : {100 * (hi / total) - 100 / len(counts):+.1f} point(s) pour la plus chargée")


if __name__ == "__main__":
    main()
