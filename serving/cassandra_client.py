"""Connexion Cassandra commune (streaming, batch, API, supervision) : compte et keyspace du groupe."""
import os
import re
from pathlib import Path


def connect(host=None, keyspace=None, user=None, password=None, port=None):
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import Cluster

    user = user or os.getenv("CASSANDRA_USERNAME")
    password = password or os.getenv("CASSANDRA_PASSWORD")
    auth = PlainTextAuthProvider(user, password) if user else None
    cluster = Cluster([host or os.getenv("CASSANDRA_HOST", "cassandra")],
                      port=int(port or os.getenv("CASSANDRA_PORT", "9042")),
                      auth_provider=auth, connect_timeout=15)
    return cluster, cluster.connect(keyspace or os.getenv("CASSANDRA_KEYSPACE", "g2"))


def schema_statements() -> list:
    text = (Path(__file__).parent / "cassandra" / "schema.cql").read_text(encoding="utf-8")
    text = re.sub(r"--[^\n]*", "", text)
    return [s.strip() for s in text.split(";") if s.strip().upper().startswith("CREATE TABLE")]


def ensure_schema(session) -> None:
    for statement in schema_statements():
        session.execute(statement, timeout=60)     # serveur partagé : un CREATE peut dépasser 10 s
