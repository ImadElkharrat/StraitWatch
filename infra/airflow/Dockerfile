# T7.1 — Airflow 3.3.2 (Python 3.12) + Java 17 + the SAME Spark 4.1.4 distribution as the cluster + project deps.
# Airflow 3.3 needs Python >= 3.11 while the Spark image is Python 3.10 → separate image. Spark itself (/opt/spark: bin,
# jars incl. the baked Delta/Kafka/JDBC jars, python/pyspark + py4j) is COPIED from straitwatch/spark: identical
# version, nothing downloaded at runtime (plan rule 8) and no 455 MB pyspark download at build time.
# Layer order: pip first, Spark copy last → a new Spark image does not re-trigger the (slow) pip layer.
ARG SPARK_IMAGE=straitwatch/spark:0.3.1
FROM ${SPARK_IMAGE} AS spark

FROM apache/airflow:3.3.2-python3.12
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
USER airflow
# delta-spark's Python metadata pins pyspark<=4.1.1 → --no-deps, exactly like the Spark image (its jar targets the
# Spark 4.1 line; verified since WP1). pyyaml / pyarrow versions are left to Airflow (it needs PyYAML > 6.0.2).
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 \
        "apache-airflow==3.3.2" apache-airflow-providers-apache-spark==6.3.4 apache-airflow-providers-postgres==7.1.1 \
        great-expectations==1.24.1 mlflow==3.17.2 pandas==2.2.3 psycopg2-binary==2.9.10 \
 && pip install --no-cache-dir --no-deps delta-spark==4.3.1
COPY --from=spark --chown=airflow:0 /opt/spark /opt/spark
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 SPARK_HOME=/opt/spark PATH=/opt/spark/bin:$PATH \
    PYTHONPATH=/opt/app/src:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip STRAITWATCH_ROOT=/opt/app \
    LAKEHOUSE_ROOT=/lakehouse PYSPARK_PYTHON=python
