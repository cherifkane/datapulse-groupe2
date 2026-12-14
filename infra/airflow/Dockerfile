# Étape 1 : on ne garde de cette image que le client Spark (identique au cluster).
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu AS spark

# Étape 2 : Airflow en Python 3.10, la même version mineure que le worker Spark.
FROM apache/airflow:2.10.5-python3.10

USER root

RUN sed -i 's|http://deb.debian.org|https://deb.debian.org|g' \
      /etc/apt/sources.list.d/debian.sources 2>/dev/null || true \
 && sed -i 's|http://deb.debian.org|https://deb.debian.org|g' /etc/apt/sources.list 2>/dev/null || true \
 && apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java

COPY --from=spark /opt/spark /opt/spark

# Mêmes JAR que l'image Spark du cluster (catalogue Iceberg JDBC sur PostgreSQL)
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/spark/jars/

# Configuration Spark générée au démarrage (secrets injectés depuis l'environnement)
COPY infra/spark/spark-defaults.conf.tmpl /opt/spark/conf-template/spark-defaults.conf
COPY infra/spark/render-conf.sh /opt/render-conf.sh

RUN mkdir -p /opt/spark/conf \
 && chmod 644 /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.6.1.jar /opt/spark/jars/postgresql-42.7.4.jar \
 && chmod 755 /opt/render-conf.sh \
 && chown -R airflow /opt/spark/conf \
 && mkdir -p /opt/data \
 && chown airflow:root /opt/data

ENV JAVA_HOME=/opt/java \
    SPARK_HOME=/opt/spark \
    PYSPARK_PYTHON=python3 \
    PATH="/opt/spark/bin:${PATH}"

USER airflow

# Fournisseur Spark d'Airflow, pilote Cassandra (capteur de fraîcheur) et pyarrow
# (vérification des Parquet par ingestion/download_tlc.py), versions bornées par Airflow
RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.10.txt" \
    apache-airflow-providers-apache-spark cassandra-driver pyarrow

# On génère la conf Spark puis on rend la main à l'entrée standard d'Airflow
ENTRYPOINT ["/opt/render-conf.sh", "/usr/bin/dumb-init", "--", "/entrypoint"]
