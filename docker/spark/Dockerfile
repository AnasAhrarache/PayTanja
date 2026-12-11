# Image Spark de PayTanja : PySpark 4.1 (pip, comme dans le cours) + runtime Iceberg 1.12
# + connecteur Kafka, téléchargés AU BUILD et copiés dans pyspark/jars (aucun
# téléchargement au démarrage, fonctionne hors ligne).
FROM python:3.12-slim-bookworm AS spark

ARG PYSPARK_VERSION=4.1.4
ARG ICEBERG_VERSION=1.12.0

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    TZ=UTC
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl tini \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

COPY docker/spark/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir pyspark==${PYSPARK_VERSION} -r /tmp/requirements.txt

# SPARK_HOME = dossier du paquet pyspark (comme indiqué au chapitre 8)
ENV SPARK_HOME=/usr/local/lib/python3.12/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${PATH}"

# Résolution des dépendances Maven une fois pour toutes, puis copie dans pyspark/jars
RUN printf 'from pyspark.sql import SparkSession\n\
s = (SparkSession.builder.master("local[1]")\n\
     .config("spark.jars.packages", "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:%s,org.apache.spark:spark-sql-kafka-0-10_2.13:%s")\n\
     .config("spark.jars.ivy", "/tmp/ivy").getOrCreate())\n\
s.stop()\n' "${ICEBERG_VERSION}" "${PYSPARK_VERSION}" > /tmp/resoudre.py \
 && python /tmp/resoudre.py \
 && cp -n /tmp/ivy/jars/*.jar ${SPARK_HOME}/jars/ \
 && rm -rf /tmp/ivy /tmp/resoudre.py \
 && ls ${SPARK_HOME}/jars | grep -E "iceberg|kafka"

RUN mkdir -p ${SPARK_HOME}/conf /home/etudiant/lakehouse/warehouse /opt/checkpoints
COPY docker/spark/spark-defaults.conf ${SPARK_HOME}/conf/spark-defaults.conf
COPY docker/spark/log4j2.properties ${SPARK_HOME}/conf/log4j2.properties

WORKDIR /opt/paytanja
ENV PYTHONPATH=/opt/paytanja
ENTRYPOINT ["/usr/bin/tini", "--"]

# ---------------------------------------------------------------------------
# Image Airflow : même environnement Spark (spark-submit fonctionne dans
# l'environnement d'Airflow, comme exigé au chapitre 8) + Airflow 3.3.2.
FROM spark AS airflow
ARG AIRFLOW_VERSION=3.3.2
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-standard \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt" \
 && pip install --no-cache-dir pyspark==4.1.4 --no-deps
ENV AIRFLOW_HOME=/opt/airflow \
    AIRFLOW__CORE__LOAD_EXAMPLES=False \
    AIRFLOW__CORE__DAGS_FOLDER=/opt/paytanja/airflow/dags \
    AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True \
    AIRFLOW__CORE__PARALLELISM=2 \
    AIRFLOW__SCHEDULER__MIN_FILE_PROCESS_INTERVAL=30
