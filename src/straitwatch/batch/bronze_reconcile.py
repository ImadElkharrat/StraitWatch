"""T3.1/T3.2 Verify — Bronze vs Kafka reconciliation (plan §12.2 'Ingestion completeness').

For each topic/partition: rows in Kafka (batch read earliest→latest) vs rows in Bronze, duplicates and gaps on
kafka_offset. Expected: diff = 0, dups = 0, gaps = 0 (when Bronze has caught up).
Exit code 1 if any check fails.
"""
from __future__ import annotations

import argparse
import os
import sys

from pyspark.sql import functions as F

from straitwatch.common.kafka import spark_options
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import BRONZE

TOPIC_TABLE = {"ais.raw": "ais_raw", "weather.marine.raw": "weather_marine_raw",
               **{f"portops.public.{t}": f"portops_cdc_{t}" for t in ("vessel_registry", "port_calls",
                                                                     "erasure_requests")}}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topics", default=",".join(TOPIC_TABLE))
    a = ap.parse_args()
    spark = get_spark("bronze-reconcile")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    ok = True
    print(f"{'topic':34s} {'part':>4s} {'kafka':>7s} {'bronze':>7s} {'diff':>5s} {'dups':>5s} {'gaps':>5s}  tombstones")
    for topic in a.topics.split(","):
        k = (spark.read.format("kafka").options(**spark_options(bootstrap)).option("subscribe", topic)
             .option("startingOffsets", "earliest").option("endingOffsets", "latest").load()
             .groupBy("partition").agg(F.count("*").alias("kafka_rows"),
                                       F.sum(F.col("value").isNull().cast("int")).alias("k_tomb")))
        b = (spark.read.format("delta").load(BRONZE[TOPIC_TABLE[topic]].path)
             .filter(F.col("kafka_topic") == topic)
             .groupBy(F.col("kafka_partition").alias("partition"))
             .agg(F.count("*").alias("bronze_rows"), F.countDistinct("kafka_offset").alias("distinct_offsets"),
                  F.min("kafka_offset").alias("lo"), F.max("kafka_offset").alias("hi"),
                  F.sum(F.col("payload").isNull().cast("int")).alias("b_tomb")))
        for r in k.join(b, "partition", "full").orderBy("partition").collect():
            kr, br = r.kafka_rows or 0, r.bronze_rows or 0
            dups = br - (r.distinct_offsets or 0)
            gaps = ((r.hi - r.lo + 1) - r.distinct_offsets) if r.hi is not None else 0
            row_ok = kr == br and dups == 0 and gaps == 0
            ok &= row_ok
            print(f"{topic:34s} {r.partition:>4d} {kr:>7d} {br:>7d} {kr - br:>5d} {dups:>5d} {gaps:>5d}  "
                  f"{r.k_tomb or 0}/{r.b_tomb or 0} {'OK' if row_ok else 'KO'}")
    print("RECONCILIATION", "OK" if ok else "FAILED")
    spark.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
