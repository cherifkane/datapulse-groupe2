#!/usr/bin/env python3
"""Vérifie Kafka, le lakehouse, Airflow et Cassandra. Code de sortie 1 si un contrôle échoue."""
import getpass
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
TOPIC = os.getenv("KAFKA_TOPIC", "g2.events")
TABLES = ["bronze.yellow_trips_raw", "bronze.trip_events_raw", "silver.yellow_trips",
          "silver.trip_events", "gold.fait_course", "gold.indicateurs_temps_reel"]
fails = 0


def report(ok, text):
    global fails
    fails += 0 if ok else 1
    print(f"  {'OK   ' if ok else 'ECHEC'}  {text}", flush=True)


def kafka():
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
                  "group.id": "g2-verify", "enable.auto.commit": False})
    try:
        topic = c.list_topics(TOPIC, timeout=10).topics[TOPIC]
        report(len(topic.partitions) == 3, f"{TOPIC} : {len(topic.partitions)} partitions")
        ends = {p: c.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)[1] for p in topic.partitions}
        report(sum(ends.values()) > 0, f"offsets de fin : {ends}")
        c.assign([TopicPartition(TOPIC, p, e - 1) for p, e in ends.items() if e > 0])
        msg = c.poll(10)
        ok = msg is not None and not msg.error()
        report(ok, f"dernier message : {msg.value()[:160].decode()}" if ok else "aucun message lisible")
    finally:
        c.close()


def lakehouse():
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[1]").appName("g2-verify")
             .config("spark.driver.memory", "512m").config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for name in TABLES:
            table = f"lake.g2_{name}"
            try:    # métadonnées Iceberg : aucun parcours des données
                n = spark.sql(f"SELECT coalesce(sum(record_count), 0) FROM {table}.data_files").first()[0]
                report(n > 0, f"{table} : {n} lignes")
            except Exception as exc:
                report(False, f"{table} : {str(exc).splitlines()[0][:120]}")
    finally:
        spark.stop()


def airflow():
    import requests
    import urllib3

    base = os.getenv("AIRFLOW_URL", "https://10.158.31.80/airflow").rstrip("/")
    tls = os.getenv("CA_CERT") or False          # certificat racine auto-signé : CA_CERT=/chemin/ca.crt
    urllib3.disable_warnings()
    if base.startswith("https"):
        user = os.getenv("AIRFLOW_USER", "g2")
        password = os.getenv("AIRFLOW_PASSWORD") or getpass.getpass(f"Mot de passe Airflow de {user} : ")
        r = requests.post(f"{base}/auth/token", json={"username": user, "password": password},
                          verify=tls, timeout=15)
    else:                                        # local : tous les utilisateurs sont administrateurs
        r = requests.get(f"{base}/auth/token", timeout=15)
    r.raise_for_status()
    head = {"Authorization": f"Bearer {r.json()['access_token']}"}
    for dag in ("g2_datapulse_daily", "g2_supervision_streaming"):
        r = requests.get(f"{base}/api/v2/dags/{dag}/dagRuns", params={"limit": 5, "order_by": "-run_after"},
                         headers=head, verify=tls, timeout=15)
        r.raise_for_status()
        states = [x["state"] for x in r.json()["dag_runs"]]
        report("success" in states, f"{dag} : {states or 'aucun run'}")


def cassandra():
    from serving.cassandra_client import connect

    if not os.getenv("CASSANDRA_PASSWORD"):
        os.environ.setdefault("CASSANDRA_USERNAME", "g2")
        os.environ["CASSANDRA_PASSWORD"] = getpass.getpass("Mot de passe Cassandra du groupe : ")
    cluster, session = connect()
    try:
        row = session.execute("SELECT written_at FROM pipeline_heartbeat WHERE job_name = %s",
                              ("streaming_indicators",)).one()
        if row is None:
            report(False, "aucun battement du streaming")
        else:
            age = (datetime.now(timezone.utc).replace(tzinfo=None) - row.written_at).total_seconds()
            report(age <= 300, f"dernière écriture du streaming il y a {age:.0f} s")
        for t in ("demand_zone_current", "duration_zone_current", "network_rate",
                  "demand_heatmap", "top_zones_month", "speed_zone_hour"):
            report(session.execute(f"SELECT * FROM {t} LIMIT 1").one() is not None, f"g2.{t} alimentée")
    finally:
        cluster.shutdown()


def main():
    start = time.time()
    print(f"DataPulse g2 - {datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} UTC")
    for title, check in (("Kafka", kafka), ("Cassandra", cassandra), ("Airflow", airflow),
                         ("Lakehouse", lakehouse)):
        print(f"== {title} ==", flush=True)
        try:
            check()
        except Exception as exc:
            report(False, f"{type(exc).__name__} : {str(exc).splitlines()[0][:150] if str(exc) else ''}")
    print(f"Durée : {time.time() - start:.0f} s - {'PLATEFORME OK' if not fails else f'{fails} échec(s)'}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(main())
