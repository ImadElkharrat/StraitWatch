"""Kafka client options for Spark (SASL/PLAIN + ACLs, hardening of the access matrix).

Every Kafka client has its own principal; the broker refuses unauthenticated connections and ACLs restrict each
principal to what it needs (infra/kafka/create_topics.sh). Spark reads with the `spark` principal: READ on the source
topics and on consumer groups `spark-kafka-*`, nothing else (no write, no topic admin).
"""
from __future__ import annotations

import os

from straitwatch.common.config import read_secret


def jaas(user: str, password: str) -> str:
    esc = password.replace("\\", "\\\\").replace('"', '\\"')
    return f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{user}" password="{esc}";'


def spark_options(bootstrap: str | None = None) -> dict[str, str]:
    """Options for spark.read/readStream.format('kafka'). KAFKA_SECURITY=none → plaintext (unit tests only)."""
    opts = {"kafka.bootstrap.servers": bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")}
    if os.environ.get("KAFKA_SECURITY", "sasl").lower() == "none":
        return opts
    user = os.environ.get("KAFKA_SASL_USER", "spark")
    opts.update({"kafka.security.protocol": "SASL_PLAINTEXT", "kafka.sasl.mechanism": "PLAIN",
                 "kafka.sasl.jaas.config": jaas(user, read_secret(f"kafka_{user}_password"))})
    return opts
