#!/bin/bash
# Kafka Connect / Debezium with the SASL/PLAIN principal `connect` (hardening, ACLs in infra/kafka/create_topics.sh).
# The JAAS line is built here from the Docker secret, so the password never appears in the compose file or `docker
# inspect`. The image's entrypoint turns CONNECT_* variables into worker properties (worker, producer, consumer, admin).
set -euo pipefail
PW=$(cat /run/secrets/kafka_connect_password)
JAAS="org.apache.kafka.common.security.plain.PlainLoginModule required username=\"connect\" password=\"${PW}\";"
for p in "" PRODUCER_ CONSUMER_ ADMIN_; do
  export "CONNECT_${p}SECURITY_PROTOCOL=SASL_PLAINTEXT" "CONNECT_${p}SASL_MECHANISM=PLAIN" \
         "CONNECT_${p}SASL_JAAS_CONFIG=${JAAS}"
done
exec /docker-entrypoint.sh start
