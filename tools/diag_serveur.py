#!/usr/bin/env python3
"""Terminal JupyterLab : python3 tools/diag_serveur.py  (n'affiche aucun secret)."""
import getpass
import importlib
import os
import socket


def check(label, fn):
    try:
        detail = fn()
        print(f"OK     {label} {detail or ''}")
    except Exception as exc:
        print(f"ECHEC  {label} : {type(exc).__name__} {str(exc).splitlines()[0][:120] if str(exc) else ''}")


def port(host, number):
    socket.create_connection((host, number), timeout=5).close()


def cassandra_droits():
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster

    auth = PlainTextAuthProvider("g2", os.getenv("CASSANDRA_PASSWORD") or getpass.getpass("Mot de passe Cassandra g2 : "))
    cluster = Cluster(["cassandra"], auth_provider=auth, connect_timeout=10)
    try:
        s = cluster.connect("g2")
        s.execute("CREATE TABLE IF NOT EXISTS diag (k int PRIMARY KEY)")
        s.execute("DROP TABLE diag")
    finally:
        cluster.shutdown()


for module in ("pyspark", "confluent_kafka", "cassandra", "requests"):
    check(f"module {module}", lambda: getattr(importlib.import_module(module), "__version__", ""))
for host, number in (("namenode", 8020), ("namenode", 9870), ("kafka", 9092), ("cassandra", 9042)):
    check(f"port {host}:{number}", lambda: port(host, number))
check("droits CREATE/DROP dans le keyspace g2", cassandra_droits)