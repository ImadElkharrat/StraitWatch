# T8.2 — Superset 6.1.0 + drivers: PyHive/thrift (Spark Thrift Server, Hive protocol) and psycopg2 (metadata DB).
ARG SUPERSET_BASE_TAG=6.1.0
FROM apache/superset:${SUPERSET_BASE_TAG}
USER root
# the official image ships a uv-managed venv in /app/.venv; install the drivers into it
RUN (command -v uv >/dev/null && uv pip install --python /app/.venv/bin/python --no-cache \
        "pyhive[hive_pure_sasl]==0.7.0" "thrift==0.20.0" "thrift-sasl==0.4.3" "psycopg2-binary==2.9.10") \
    || /app/.venv/bin/python -m pip install --no-cache-dir \
        "pyhive[hive_pure_sasl]==0.7.0" "thrift==0.20.0" "thrift-sasl==0.4.3" "psycopg2-binary==2.9.10"
COPY superset_config.py /app/pythonpath/superset_config.py
COPY init.sh /app/straitwatch-init.sh
RUN chmod 0755 /app/straitwatch-init.sh
USER superset
