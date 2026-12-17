"""Bronze streaming queries (plan B2, §5.6): Kafka → Delta, lossless, with technical columns.

- bronze_ais      ais.raw            → bronze.ais_raw            (+ mmsi_token from the Kafka key)
- bronze_cdc      portops.public.*   → bronze.portops_cdc_<table> (one query, foreachBatch, idempotent txnAppId)
- bronze_weather  weather.marine.raw → bronze.weather_marine_raw
Exactly-once: Delta sink + checkpoint (direct queries); txnAppId/txnVersion for foreachBatch writes.
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from straitwatch.common.config import lakehouse_root
from straitwatch.common.hashing import token_col
from straitwatch.common.tables import BRONZE

CDC_TOPICS = {f"portops.public.{t}": f"portops_cdc_{t}" for t in ("vessel_registry", "port_calls", "erasure_requests")}


def header(name: str):
    """ANSI-safe header lookup: headers[0] raises on an empty array; try_element_at returns NULL (plan rule 10)."""
    return F.expr(f"cast(try_element_at(filter(headers, h -> h.key = '{name}'), 1).value as string)")


def kafka_to_bronze(df: DataFrame, *, pepper: str | None = None, default_source: str | None = None) -> DataFrame:
    """Kafka source rows (key, value, topic, partition, offset, timestamp, headers) → Bronze columns."""
    key = F.nullif(F.col("key").cast("string"), F.lit(""))
    cols = [
        F.col("value").cast("string").alias("payload"),
        key.alias("kafka_key"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingest_ts"),
        F.to_date(F.current_timestamp()).alias("ingest_date"),
    ]
    if default_source is not None:
        cols.insert(1, F.coalesce(header("source"), F.lit(default_source)).alias("source"))
    if pepper is not None:
        cols.append(token_col(pepper, key).alias("mmsi_token"))  # technical key for erasure (never logged)
        cols.append(F.lit(None).cast("string").alias("source_file"))
    return df.select(*cols)


def _kafka(spark, bootstrap: str, topics: str, max_offsets: int):
    from straitwatch.common.kafka import spark_options

    return (spark.readStream.format("kafka")
            .options(**spark_options(bootstrap))          # SASL/PLAIN principal `spark` (READ-only ACLs)
            .option("subscribe", topics)
            .option("startingOffsets", "earliest")  # first run only; the checkpoint takes over afterwards
            .option("includeHeaders", "true")
            .option("maxOffsetsPerTrigger", max_offsets)
            .option("failOnDataLoss", "false")
            .load())


def ais_batch_writer(optout_tokens, app_id: str = "bronze_ais"):
    """Opposition list applied BEFORE the first write (GDPR Art. 21): the list is re-read for every micro-batch, so an
    erasure becomes effective within one trigger. Idempotent on replay (txnAppId / txnVersion = batch_id)."""
    from straitwatch.common.optout import drop_optout

    def _write(batch_df: DataFrame, batch_id: int) -> None:
        kept = drop_optout(batch_df, optout_tokens())
        (kept.write.format("delta").mode("append")
         .option("txnAppId", app_id).option("txnVersion", batch_id)
         .save(BRONZE["ais_raw"].path))
    return _write


def start_bronze_ais(spark, bootstrap: str, pepper: str, trigger="5 seconds", max_offsets=200_000,
                     available_now=False, optout_tokens=None):
    """optout_tokens: callable returning the opposition list (None = unfiltered, unit tests only)."""
    src = kafka_to_bronze(_kafka(spark, bootstrap, "ais.raw", max_offsets), pepper=pepper, default_source="aisstream")
    w = (src.writeStream.queryName("bronze_ais").foreachBatch(ais_batch_writer(optout_tokens or (lambda: [])))
         .option("checkpointLocation", f"{lakehouse_root()}/_checkpoints/bronze_ais"))
    return _trigger(w, available_now, trigger).start()


def _trigger(w, available_now: bool, trigger: str):
    return w.trigger(availableNow=True) if available_now else w.trigger(processingTime=trigger)


def start_bronze_weather(spark, bootstrap: str, trigger="60 seconds", available_now=False):
    t = BRONZE["weather_marine_raw"]
    src = kafka_to_bronze(_kafka(spark, bootstrap, "weather.marine.raw", 10_000), default_source="open-meteo")
    w = (src.writeStream.format("delta").queryName("bronze_weather").outputMode("append")
         .option("checkpointLocation", f"{lakehouse_root()}/_checkpoints/bronze_weather"))
    return _trigger(w, available_now, trigger).start(t.path)


def cdc_batch_writer(app_id: str = "bronze_cdc"):
    def _write(batch_df: DataFrame, batch_id: int) -> None:
        batch_df.persist()
        for topic, tbl in CDC_TOPICS.items():
            part = batch_df.filter(F.col("kafka_topic") == topic)
            # idempotent: a replayed batch_id is skipped by Delta (txnAppId/txnVersion), even when the part is empty
            (part.write.format("delta").mode("append")
             .option("txnAppId", f"{app_id}:{tbl}").option("txnVersion", batch_id)
             .save(BRONZE[tbl].path))
        batch_df.unpersist()
    return _write


def start_bronze_cdc(spark, bootstrap: str, trigger="5 seconds", max_offsets=100_000, available_now=False):
    src = kafka_to_bronze(_kafka(spark, bootstrap, ",".join(CDC_TOPICS), max_offsets))
    w = (src.writeStream.queryName("bronze_cdc").foreachBatch(cdc_batch_writer())
         .option("checkpointLocation", f"{lakehouse_root()}/_checkpoints/bronze_cdc"))
    return _trigger(w, available_now, trigger).start()
