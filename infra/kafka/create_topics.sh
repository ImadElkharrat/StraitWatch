#!/bin/bash
# T1.4 — create Kafka topics (plan §4.4) + hardening: ACLs per principal (SASL/PLAIN, StandardAuthorizer).
# Idempotent (--if-not-exists; ACL adds are idempotent). Run by the one-shot kafka-init service as `admin`.
set -euo pipefail
BS=${BOOTSTRAP:-kafka:9092}
CFG=/tmp/admin.properties
{ echo "security.protocol=SASL_PLAINTEXT"; echo "sasl.mechanism=PLAIN"
  echo "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"admin\" password=\"$(cat /run/secrets/kafka_admin_password)\";"
} > "$CFG"
chmod 600 "$CFG"
K="/opt/kafka/bin/kafka-topics.sh --command-config $CFG"
DAY=86400000
create() { # name partitions retention_ms [extra config...]
  local name=$1 parts=$2 ret=$3; shift 3
  $K --bootstrap-server "$BS" --create --if-not-exists --topic "$name" --partitions "$parts" \
     --replication-factor 1 --config retention.ms="$ret" "$@"
  # align retention when the topic already existed
  /opt/kafka/bin/kafka-configs.sh --command-config "$CFG" --bootstrap-server "$BS" --alter --entity-type topics \
     --entity-name "$name" --add-config retention.ms="$ret" > /dev/null
}
create ais.raw                          3 $((7*DAY))  --config compression.type=lz4
create ais.dlq                          1 $((14*DAY))
create weather.marine.raw               1 $((7*DAY))
create portops.public.port_calls        1 $((7*DAY))
create portops.public.vessel_registry   1 $((7*DAY))
create portops.public.erasure_requests  1 $((7*DAY))
echo "topics:"; $K --bootstrap-server "$BS" --list

# ---------------------------------------------------------------- ACLs (least privilege; admin = super user)
A="/opt/kafka/bin/kafka-acls.sh --command-config $CFG --bootstrap-server $BS --add --force"
# NiFi: produces the raw feeds (live / replay / weather) and the dead-letter topic
for t in ais.raw ais.dlq weather.marine.raw; do
  $A --allow-principal User:nifi --operation Write --operation Describe --topic "$t" > /dev/null
done
# Kafka Connect / Debezium: its internal topics, the CDC topics, its worker group
$A --allow-principal User:connect --operation All --topic connect_ --resource-pattern-type prefixed > /dev/null
$A --allow-principal User:connect --operation Write --operation Describe --operation Create \
   --topic portops. --resource-pattern-type prefixed > /dev/null
$A --allow-principal User:connect --operation All --group connect-cluster > /dev/null
$A --allow-principal User:connect --operation Describe --operation DescribeConfigs --cluster > /dev/null
# Spark: READ only (streaming Bronze + batch reconciliation); Spark generates group ids spark-kafka-*
for t in ais.raw weather.marine.raw; do
  $A --allow-principal User:spark --operation Read --operation Describe --topic "$t" > /dev/null
done
$A --allow-principal User:spark --operation Read --operation Describe --topic portops.public. \
   --resource-pattern-type prefixed > /dev/null
$A --allow-principal User:spark --operation Read --group spark-kafka- --resource-pattern-type prefixed > /dev/null
# host tools (late-data / bad-data injector): write the AIS topic only
$A --allow-principal User:tools --operation Write --operation Describe --topic ais.raw > /dev/null
echo "ACLs:"; /opt/kafka/bin/kafka-acls.sh --command-config "$CFG" --bootstrap-server "$BS" --list \
  | grep -c "principal=User" | sed 's/^/  entries: /'
