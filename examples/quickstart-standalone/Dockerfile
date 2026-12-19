# Two images from one file (docker-compose.yml builds them by target):
#
#   spark    a Spark 4.1 Standalone node (master and worker run this) with the Iceberg and
#            S3 jars the REST catalog needs
#   airflow  Airflow 3.4 with the same Spark and Java, so `spark-submit` runs in the task
#            (client mode), and the remediator with its cluster policy
#
# Built from the repository root: `docker compose build` in this directory does that.
ARG SPARK_IMAGE=apache/spark:4.1.4-scala2.13-java17-python3-ubuntu

FROM ${SPARK_IMAGE} AS spark
USER root
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar /opt/spark/jars/
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar /opt/spark/jars/
RUN chmod 644 /opt/spark/jars/iceberg-*.jar
USER spark

FROM apache/airflow:3.4.1 AS airflow
USER root
COPY --from=spark /opt/java/openjdk /opt/java/openjdk
COPY --from=spark /opt/spark /opt/spark
COPY pyproject.toml README.md LICENSE /src/
COPY remediator /src/remediator
COPY infra/sql /src/infra/sql
RUN chown -R airflow:0 /src && mkdir -p /spark-events /out && chown airflow:0 /spark-events /out
ENV JAVA_HOME=/opt/java/openjdk SPARK_HOME=/opt/spark SPARK_CONF_DIR=/opt/spark/conf
ENV PATH=/opt/spark/bin:/opt/java/openjdk/bin:$PATH
COPY examples/quickstart-standalone/conf/spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER airflow
# pyiceberg is what a Python task uses to reach the REST catalog; PyYAML and psycopg2 are
# already in Airflow's own packages.
RUN pip install --no-cache-dir /src pyiceberg
COPY --chown=airflow:0 infra/airflow/config/airflow_local_settings.py /opt/airflow/config/
