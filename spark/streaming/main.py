"""Streaming DataPulse : spark-submit --master local[1] --driver-memory 512m spark/streaming/main.py"""
import logging
import os
import sys
import time
from pathlib import Path

os.environ["TZ"] = "UTC"        # collect() rend des dates en heure du processus : on la fige
time.tzset()
HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path[:0] = [str(HERE), str(ROOT)]

from pyspark.sql import SparkSession  # noqa: E402

import contract as C  # noqa: E402
import pipeline as P  # noqa: E402
import sinks  # noqa: E402
from progress_log import ProgressLogger  # noqa: E402
from reference import ReferenceCache  # noqa: E402

GROUPE = os.getenv("GROUPE", "g2")


def build_spark() -> SparkSession:
    return (SparkSession.builder.appName(f"{GROUPE}-streaming")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", str(C.SHUFFLE_PARTITIONS))
            .config("spark.sql.streaming.stopGracefullyOnShutdown", "true")
            # Driver limité à 512 Mo : on borne tout ce que Spark garde en mémoire.
            .config("spark.ui.enabled", "false")
            .config("spark.ui.retainedJobs", "20")
            .config("spark.ui.retainedStages", "20")
            .config("spark.sql.ui.retainedExecutions", "5")
            .config("spark.sql.streaming.minBatchesToRetain", "10")
            .config("spark.sql.streaming.checkpoint.fileChecksum.enabled", "false")
            .config("spark.sql.streaming.disabledV2MicroBatchReaders",
                    "org.apache.spark.sql.kafka010.KafkaSourceProvider")
            .getOrCreate())


def ensure_tables(spark: SparkSession) -> None:
    """Crée les tables du flux (personne ne lance de script SQL sur le serveur)."""
    text = (ROOT / "sql" / "10_streaming_tables.sql").read_text(encoding="utf-8")
    text = "\n".join(line.split("--")[0] for line in text.splitlines())
    for statement in filter(None, (s.strip() for s in text.split(";"))):
        spark.sql(statement)


def ensure_cassandra() -> None:
    from serving.cassandra_client import connect, ensure_schema

    cluster, session = connect()
    try:
        ensure_schema(session)
    finally:
        cluster.shutdown()


def regler_memoire(spark: SparkSession) -> None:
    """Le driver est fixé à 512 Mo par la plateforme : on demande à la JVM de rendre le tas libre."""
    jvm = spark._jvm
    bean = jvm.java.lang.management.ManagementFactory.getPlatformMXBean(
        jvm.java.lang.Class.forName("com.sun.management.HotSpotDiagnosticMXBean"))
    bean.setVMOption("MinHeapFreeRatio", "10")
    bean.setVMOption("MaxHeapFreeRatio", "20")


def rendre_memoire(spark) -> None:
    """Demande à la JVM de rendre au système la mémoire native libérée (glibc la conserve sinon)."""
    jvm, passerelle = spark._jvm, spark.sparkContext._gateway

    def tableau(classe, *valeurs):
        t = passerelle.new_array(classe, len(valeurs))
        for i, v in enumerate(valeurs):
            t[i] = v
        return t

    classe = jvm.java.lang.Class
    try:
        invoquer = classe.forName("javax.management.MBeanServer").getMethod("invoke", tableau(
            classe, classe.forName("javax.management.ObjectName"), classe.forName("java.lang.String"),
            classe.forName("[Ljava.lang.Object;"), classe.forName("[Ljava.lang.String;")))
        nom = jvm.javax.management.ObjectName("com.sun.management:type=DiagnosticCommand")
        serveur = jvm.java.lang.management.ManagementFactory.getPlatformMBeanServer()
        retour = invoquer.invoke(serveur, tableau(jvm.java.lang.Object, nom, "systemTrimNativeHeap", None, None))
        logging.getLogger("streaming.memoire").info("%s", str(retour).strip())
    except Exception as exc:                                # JVM sans cette commande : on continue
        logging.getLogger("streaming.memoire").warning("memoire native non rendue : %s", str(exc).splitlines()[0])


def etat_memoire(spark) -> None:
    """Journalise la mémoire de la JVM : total (RSS), tas, hors-tas et nombre de threads."""
    fabrique = spark._jvm.java.lang.management.ManagementFactory
    memoire = fabrique.getMemoryMXBean()
    tas, hors_tas = memoire.getHeapMemoryUsage(), memoire.getNonHeapMemoryUsage()
    pid = fabrique.getRuntimeMXBean().getName().split("@")[0]
    statut = Path(f"/proc/{pid}/status").read_text()
    rss_ko = int(statut.split("VmRSS:")[1].split()[0])
    mo = 1024 * 1024
    logging.getLogger("streaming.memoire").info(
        "rss=%d Mo, tas utilise=%d reserve=%d, hors_tas=%d, threads=%d, coeurs=%d, gc=%s",
        rss_ko // 1024, tas.getUsed() // mo, tas.getCommitted() // mo, hors_tas.getCommitted() // mo,
        fabrique.getThreadMXBean().getThreadCount(), spark._jvm.java.lang.Runtime.getRuntime().availableProcessors(),
        ",".join(g.getName() for g in fabrique.getGarbageCollectorMXBeans()))


def surveiller(spark, demarreurs: dict, pause: int = 30, max_echecs: int = 5, fenetre_s: int = 600) -> None:
    """Relance seulement la requête tombée. Spark 4.1.1 peut lever une NullPointerException dans les
    métriques Kafka quand il rejoue un lot interrompu (SPARK-55271) : redémarrer tout le processus
    interromprait les autres requêtes et recommencerait sans fin."""
    requetes = {nom: demarrer() for nom, demarrer in demarreurs.items()}
    echecs = {nom: [] for nom in demarreurs}
    while True:
        time.sleep(pause)
        for nom, requete in requetes.items():
            if requete.isActive:
                continue
            maintenant = time.monotonic()
            echecs[nom] = [t for t in echecs[nom] if maintenant - t < fenetre_s] + [maintenant]
            erreur = str(requete.exception()).splitlines()[0][:200]
            if len(echecs[nom]) > max_echecs:
                raise RuntimeError(f"{nom} : trop d'échecs, dernier : {erreur}")
            logging.getLogger("streaming.main").warning("relance de %s après : %s", nom, erreur)
            requetes[nom] = demarreurs[nom]()
        spark._jvm.java.lang.System.gc()                  # rend la mémoire Java inutilisée
        rendre_memoire(spark)
        etat_memoire(spark)


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")
    regler_memoire(spark)
    ensure_tables(spark)
    if C.CASSANDRA_ENABLED:
        ensure_cassandra()

    spark.streams.addListener(ProgressLogger())
    raw = P.read_kafka(spark)
    rt = {"processingTime": f"{C.TRIGGER_SECONDS} seconds"}
    store = {"processingTime": f"{C.STORAGE_TRIGGER_SECONDS} seconds"}
    ref = ReferenceCache()
    demarreurs = {
        "silver_events": lambda: P.start_stockage(raw, C.CHECKPOINT_BASE, store),
    }
    for nom in ("ind1_ind4", "ind2", "ind3_ind5"):
        demarreurs[nom] = lambda nom=nom: P.start_indicators(
            raw, ref, sinks.write_indicators, C.CHECKPOINT_BASE, rt, only=nom)[0]
    surveiller(spark, demarreurs)
    return 0


if __name__ == "__main__":
    sys.exit(main())
