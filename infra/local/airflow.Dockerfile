FROM apache/hadoop:3.4.1 AS hadoop
FROM eclipse-temurin:17-jre AS java

FROM apache/airflow:3.4.0-python3.12
USER root
RUN find /etc/apt -name '*.list' -o -name '*.sources' | xargs -r sed -i 's|http://|https://|g' \
 && apt-get update && apt-get install -y --no-install-recommends procps curl \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/spark-conf && chown airflow:root /opt/spark-conf
COPY --from=java /opt/java/openjdk /opt/java
COPY --from=hadoop /opt/hadoop /opt/hadoop
RUN printf '<configuration><property><name>fs.defaultFS</name><value>hdfs://namenode:8020</value></property><property><name>dfs.replication</name><value>1</value></property></configuration>' \
      > /opt/hadoop/etc/hadoop/core-site.xml
COPY infra/spark/spark-defaults.conf.tmpl /opt/spark-conf-template/spark-defaults.conf
COPY --chmod=755 infra/spark/render-conf.sh /opt/render-conf.sh
USER airflow
RUN pip install apache-airflow==3.4.0 apache-airflow-providers-apache-spark \
      apache-airflow-providers-standard pyspark==4.1.1 cassandra-driver \
 && pip uninstall -y pyspark-client \
 && pip install --force-reinstall --no-deps pyspark==4.1.1 \
 && python -c "import pyspark.sql" \
 && pip cache purge
ADD --chown=50000:0 --chmod=644 https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.11.0/iceberg-spark-runtime-4.1_2.13-1.11.0.jar /home/airflow/.local/lib/python3.12/site-packages/pyspark/jars/
ADD --chown=50000:0 --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /home/airflow/.local/lib/python3.12/site-packages/pyspark/jars/
ENV JAVA_HOME=/opt/java \
    SPARK_HOME=/home/airflow/.local/lib/python3.12/site-packages/pyspark \
    SPARK_CONF_DIR=/opt/spark-conf \
    PYSPARK_PYTHON=python3 \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    HADOOP_STREAMING_JAR=/opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.4.1.jar
ENV PATH="${PATH}:/opt/hadoop/bin"
ENTRYPOINT ["/opt/render-conf.sh", "/usr/bin/dumb-init", "--", "/entrypoint"]
