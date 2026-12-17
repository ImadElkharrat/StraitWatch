#!/bin/bash
# Remove Ivy-resolved duplicates of libraries that Spark already ships (different versions on one classpath →
# NoSuchMethodError, e.g. Jackson 2.13 vs Spark's Jackson). Keeps only what Spark does not provide.
set -euo pipefail
JARS=${1:-/opt/spark/jars}
cd "$JARS"
for j in *.jar; do
  case "$j" in
    io.delta_*|io.unitycatalog_*|io.airlift_*|org.locationtech.jts_*) ;;                         # Delta + its deps
    org.apache.spark_spark-sql-kafka*|org.apache.spark_spark-token-provider-kafka*) ;;           # Kafka source
    org.apache.kafka_*|org.apache.commons_commons-pool2*|org.postgresql_*) ;;
    [a-z]*.[a-z]*_*) rm -f "$j"; echo "pruned $j" ;;                                             # other Ivy copies
  esac
done
