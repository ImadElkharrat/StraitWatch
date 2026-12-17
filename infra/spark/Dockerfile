# T1.3 — StraitWatch Spark image: official apache/spark + Delta/Kafka/JDBC jars baked in (no --packages at runtime).
ARG SPARK_BASE_TAG=4.1.4-scala2.13-java21-python3-ubuntu
ARG JDK_TAG=21.0.12.1_1-jdk-noble

# Thrift Server authentication (hive.server2.authentication=CUSTOM): one class compiled against the exact Spark jars
FROM apache/spark:${SPARK_BASE_TAG} AS sparkjars
FROM eclipse-temurin:${JDK_TAG} AS thriftauth
COPY --from=sparkjars /opt/spark/jars /spark-jars
COPY infra/spark/auth/FilePasswdAuthenticationProvider.java /src/org/straitwatch/auth/
RUN mkdir /out && javac --release 21 -cp "/spark-jars/*" -d /out /src/org/straitwatch/auth/*.java \
 && jar cf /straitwatch-thrift-auth.jar -C /out .

FROM apache/spark:${SPARK_BASE_TAG}

USER root
ENV DELTA_VERSION=4.3.1 SPARK_VERSION=4.1.4 PG_JDBC_VERSION=42.7.8
ARG PIP_DEFAULT_TIMEOUT=120
ARG PIP_RETRIES=10
# Python deps. delta-spark with --no-deps: pyspark is already in the image (/opt/spark/python) — avoids a 2nd copy.
# GX is added in its own layer below (WP4); MLflow in WP6.
RUN --mount=type=cache,target=/root/.cache/pip pip install \
        pyyaml==6.0.2 pandas==2.2.3 pyarrow==18.1.0 psycopg2-binary==2.9.10 requests==2.32.3 pytest==8.3.4 \
 && pip install --no-deps delta-spark==${DELTA_VERSION} importlib_metadata==8.5.0 zipp==3.21.0

# Bake jars: resolve once with Ivy at BUILD time, then copy the resolved jars into $SPARK_HOME/jars.
COPY infra/spark/warmup.py /tmp/warmup.py
RUN /opt/spark/bin/spark-submit --master local[1] \
        --conf spark.jars.ivy=/tmp/ivy \
        --packages io.delta:delta-spark_4.1_2.13:${DELTA_VERSION},org.apache.spark:spark-sql-kafka-0-10_2.13:${SPARK_VERSION},org.postgresql:postgresql:${PG_JDBC_VERSION} \
        /tmp/warmup.py \
 && cp -n /tmp/ivy/jars/*.jar /opt/spark/jars/ \
 && rm -rf /tmp/ivy /tmp/warmup.py

# WP4 — Great Expectations Core (>= 1.19 for Spark 4; 1.24.1 released > 2 weeks before use). Separate layer so the
# baked-jar layer above stays cached. pandas stays pinned (GX brings its own constraints).
RUN --mount=type=cache,target=/root/.cache/pip pip install great-expectations==1.24.1 pandas==2.2.3

# WP6 — MLflow (3.17.2: released > 2 weeks before use) for tracking + registry (aliases), matplotlib for EDA/plots.
RUN --mount=type=cache,target=/root/.cache/pip pip install mlflow==3.17.2 matplotlib==3.9.2 pandas==2.2.3

COPY infra/spark/spark-defaults.conf /opt/spark/conf/spark-defaults.conf
COPY pyproject.toml /opt/app/pyproject.toml
COPY src /opt/app/src
COPY config /opt/app/config
COPY sql /opt/app/sql
ENV STRAITWATCH_ROOT=/opt/app PYTHONPATH=/opt/app/src:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    LAKEHOUSE_ROOT=/lakehouse PYSPARK_PYTHON=python3
RUN ln -sf $(ls /opt/spark/python/lib/py4j-*-src.zip | head -1) /opt/spark/python/lib/py4j-src.zip \
 && mkdir -p /lakehouse && chown -R spark:spark /lakehouse /opt/app
WORKDIR /opt/app
USER spark

# Remove Ivy duplicates of jars Spark already ships (Jackson/Parquet/Hadoop/log4j… → NoSuchMethodError, WP7)
USER root
COPY infra/spark/prune_jars.sh /tmp/prune_jars.sh
RUN bash /tmp/prune_jars.sh /opt/spark/jars && rm /tmp/prune_jars.sh
USER spark

# WP9 hardening — Thrift Server authentication provider (last layer: the layers above stay cached)
COPY --from=thriftauth --chown=spark:spark /straitwatch-thrift-auth.jar /opt/spark/jars/straitwatch-thrift-auth.jar
