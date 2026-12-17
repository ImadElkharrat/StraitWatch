#!/bin/bash
# Dev-machine helper: run ONE Spark job at a time in the straitwatch/spark image (low-memory machine, ADR-006).
#   tools/oneshot.sh stream "bronze_ais"                    → streaming app, --available-now, given queries
#   tools/oneshot.sh job batch/gold_batch.py [args...]      → any batch job
set -euo pipefail
export MSYS_NO_PATHCONV=1
ROOT="$(cd "$(dirname "$0")/.." && pwd -W 2>/dev/null || pwd)"
TAG=${ONESHOT_TAG:-$(sed -n 's/^SPARK_TAG=//p' "$ROOT/.env" | tr -d '\r')}
RUN=(docker run --rm --network straitwatch_data -m 1500m --hostname oneshot
     -v straitwatch_lakehouse:/lakehouse -v "$ROOT/src:/opt/app/src:ro" -v "$ROOT/config:/opt/app/config:ro"
     -v "$ROOT/sql:/opt/app/sql:ro" -v "$ROOT/docs:/opt/app/docs" -v "$ROOT/notebooks:/opt/app/notebooks"
     -v "$ROOT/secrets/pepper:/run/secrets/pepper:ro" -v "$ROOT/secrets/pg_meta_password:/run/secrets/pg_meta_password:ro" -v "$ROOT/secrets/pg_ops_password:/run/secrets/pg_ops_password:ro"
     -v "$ROOT/secrets/kafka_spark_password:/run/secrets/kafka_spark_password:ro"
     -e KAFKA_BOOTSTRAP=kafka:9092 -e SERVING_PG_HOST=pg-meta -e OPS_PG_HOST=pg-ops
     -e GIT_SHA="$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo uncommitted)" "straitwatch/spark:$TAG"
     /opt/spark/bin/spark-submit --master 'local[2]' --conf spark.driver.memory=1000m)
case "$1" in
  stream) "${RUN[@]}" /opt/app/src/straitwatch/streaming/app.py --available-now --queries "$2" ;;
  job)    shift; job="$1"; shift; "${RUN[@]}" "/opt/app/src/straitwatch/$job" "$@" ;;
esac
