"""The single StraitWatch streaming application (plan D4): one Spark driver, several queries.

spark-submit .../streaming/app.py --queries bronze_ais,bronze_cdc,bronze_weather,silver_ais,silver_cdc
"""
from __future__ import annotations

import argparse
import os

from straitwatch.common.config import read_secret
from straitwatch.common.logging import get_logger
from straitwatch.common.optout import load_tokens
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import BRONZE, GOLD, GOLD_DQ, SILVER, create_all
from straitwatch.streaming import bronze, gold_rt

log = get_logger("streaming.app")
CDC_TABLES = ("vessel_registry", "port_calls", "erasure_requests")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--queries", default="bronze_ais,bronze_cdc,bronze_weather,silver_ais,silver_cdc,"
                                         "gold_rt_minute,gold_rt_hourly,last_position")
    ap.add_argument("--available-now", action="store_true",
                    help="process what is available, then stop (one-shot catch-up; dev machine runs steps one by one)")
    a = ap.parse_args()
    queries = [q.strip() for q in a.queries.split(",") if q.strip()]
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")

    spark = get_spark("straitwatch-streaming")
    create_all(spark, BRONZE)  # idempotent: tables + governance properties exist before the first write
    create_all(spark, SILVER)
    create_all(spark, GOLD_DQ)
    create_all(spark, GOLD)
    pepper = read_secret("pepper")
    now = a.available_now
    serving_cache = {}

    def serving():
        if "db" not in serving_cache:
            from straitwatch.common.pg import ServingDB
            use = os.environ.get("SERVING_PG_HOST", "pg-meta") != "none"
            serving_cache["db"] = ServingDB() if use else None
        return serving_cache["db"]

    def optout() -> list[str]:   # opposition list, re-read every Bronze micro-batch (no serving DB → tests only)
        return load_tokens(serving()) if serving() else []

    def silver_ais():
        from straitwatch.quality.runner import PandasGate
        from straitwatch.streaming.silver import Ctx, start_silver_ais, zones

        start_silver_ais(Ctx(spark, pepper, zones(), gate=PandasGate(), serving=serving()), available_now=now)

    def silver_cdc():
        from straitwatch.streaming.silver_cdc import start_silver_cdc

        for t in CDC_TABLES:
            start_silver_cdc(spark, t, pepper, available_now=now)

    starters = {
        "bronze_ais": lambda: bronze.start_bronze_ais(spark, bootstrap, pepper, available_now=now,
                                                      optout_tokens=optout),
        "bronze_cdc": lambda: bronze.start_bronze_cdc(spark, bootstrap, available_now=now),
        "bronze_weather": lambda: bronze.start_bronze_weather(spark, bootstrap, available_now=now),
        "silver_ais": silver_ais,
        "silver_cdc": silver_cdc,
        "gold_rt_minute": lambda: gold_rt.start_gold_rt_minute(spark, gold_rt.thresholds(), serving(),
                                                               available_now=now),
        "gold_rt_hourly": lambda: gold_rt.start_gold_rt_hourly(spark, gold_rt.thresholds(), available_now=now),
        "last_position": lambda: gold_rt.start_last_position(spark, gold_rt.thresholds(), serving(),
                                                             available_now=now),
    }
    if now:  # one-shot: run the queries IN ORDER, each drains what is available before the next one starts
        # (bronze before silver: otherwise Silver may read Bronze before the new data is committed)
        for q in queries:
            before = {s.id for s in spark.streams.active}
            starters[q]()
            for s in [s for s in spark.streams.active if s.id not in before]:
                s.awaitTermination()
            log.info("available-now query drained: %s", q)
        log.info("available-now run finished: %s", queries)
        return
    for q in queries:
        starters[q]()
        log.info("started query %s", q)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
