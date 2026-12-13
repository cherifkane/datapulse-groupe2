FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root

# Runtime Iceberg pour Spark 3.5 et pilote PostgreSQL (catalogue JDBC)
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.6.1/iceberg-spark-runtime-3.5_2.12-1.6.1.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/spark/jars/

COPY spark-defaults.conf.tmpl /opt/spark/conf-template/spark-defaults.conf
COPY render-conf.sh /opt/render-conf.sh

# /opt/spark/conf n'existe pas dans cette image : on le crée.
RUN mkdir -p /opt/spark/conf /opt/spark/work-dir \
 && chmod 644 /opt/spark/jars/iceberg-spark-runtime-3.5_2.12-1.6.1.jar /opt/spark/jars/postgresql-42.7.4.jar \
 && chmod 755 /opt/render-conf.sh \
 && chown -R spark:spark /opt/spark/conf /opt/spark/work-dir

USER spark
ENTRYPOINT ["/opt/render-conf.sh"]
