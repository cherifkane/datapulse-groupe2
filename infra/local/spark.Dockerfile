FROM python:3.12-slim-bookworm
RUN find /etc/apt -name '*.list' -o -name '*.sources' | xargs -r sed -i 's|http://|https://|g' \
 && apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && ln -s "/usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture)" /opt/java
RUN pip install --no-cache-dir pyspark==4.1.1 confluent-kafka requests cassandra-driver
ENV JAVA_HOME=/opt/java \
    SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark \
    SPARK_CONF_DIR=/opt/spark-conf \
    PYSPARK_PYTHON=python3
ENV PATH="${SPARK_HOME}/bin:${PATH}"
# Iceberg, pilote PostgreSQL et connecteur Kafka (avec ses dépendances)
RUN echo "print('ok')" > /tmp/ok.py \
 && spark-submit --master local[1] --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,org.postgresql:postgresql:42.7.4 /tmp/ok.py \
 && cp /root/.ivy2*/jars/*.jar "$SPARK_HOME/jars/" && rm -rf /root/.ivy2* /tmp/ok.py
COPY infra/spark/spark-defaults.conf.tmpl /opt/spark-conf-template/spark-defaults.conf
COPY infra/spark/render-conf.sh /opt/render-conf.sh
RUN mkdir -p /opt/spark-conf && chmod 755 /opt/render-conf.sh
ENTRYPOINT ["/opt/render-conf.sh"]
