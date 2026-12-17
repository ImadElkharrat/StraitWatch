"""T4.5 — Silver CDC: apply Debezium c/u/r/d events from Bronze to current-state Silver tables (plan B8).

- envelope parsed with an explicit schema; tombstones (payload NULL) skipped — the 'd' event carries the key
- latest change per key inside the micro-batch, ordered by (ts_ms, kafka_offset)
- MERGE: d → delete; c/u/r → upsert only if newer (source_ts_ms) — replaying Bronze rebuilds the same state
- data minimisation: owner/agent contacts and master name dropped; agent e-mail → agent_ref token; MMSI → token
"""
from __future__ import annotations

from collections.abc import Callable

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from straitwatch.common.config import lakehouse_root
from straitwatch.common.hashing import token_col
from straitwatch.common.logging import get_logger
from straitwatch.common.tables import BRONZE, SILVER

log = get_logger("silver_cdc")

ROW_SCHEMAS = {
    "vessel_registry": "mmsi BIGINT, imo BIGINT, name STRING, callsign STRING, flag STRING, ship_type INT, "
                       "length_m STRING, beam_m STRING, owner_name STRING, owner_email STRING, owner_phone STRING, "
                       "agent_name STRING, agent_email STRING, agent_phone STRING, created_at STRING, "
                       "updated_at STRING",
    "port_calls": "call_id BIGINT, mmsi BIGINT, port STRING, declared_eta STRING, berth STRING, status STRING, "
                  "master_name STRING, agent_email STRING, created_at STRING, updated_at STRING",
    "erasure_requests": "request_id BIGINT, subject_mmsi BIGINT, requested_at STRING, status STRING, "
                        "completed_at STRING, note STRING",
}
KEYS = {"vessel_registry": ("mmsi", "vessel_token"), "port_calls": ("call_id", "call_id"),
        "erasure_requests": ("request_id", "request_id")}


def _ts(c: str):
    return F.expr(f"try_cast(r.{c} as timestamp)")  # Debezium ZonedTimestamp: ISO-8601 with 'Z'


def _dbl(c: str):
    return F.expr(f"try_cast(r.{c} as double)")    # decimal.handling.mode = string


def project(table: str, pepper: str):
    """Silver columns from struct `r` (= after, or before for deletes) — no PII leaves this function."""
    if table == "vessel_registry":
        return [token_col(pepper, F.col("r.mmsi")).alias("vessel_token"), F.col("r.imo").alias("imo"),
                F.col("r.flag").alias("flag"), F.col("r.ship_type").alias("ship_type"),
                _dbl("length_m").alias("length_m"), _dbl("beam_m").alias("beam_m"),
                _ts("created_at").alias("created_ts"), _ts("updated_at").alias("updated_ts")]
    if table == "port_calls":
        return [F.col("r.call_id").alias("call_id"), token_col(pepper, F.col("r.mmsi")).alias("vessel_token"),
                F.col("r.port").alias("port"), _ts("declared_eta").alias("declared_eta"),
                F.col("r.berth").alias("berth"), F.col("r.status").alias("status"),
                token_col(pepper, F.lower(F.col("r.agent_email"))).alias("agent_ref"),
                _ts("created_at").alias("created_ts"), _ts("updated_at").alias("updated_ts")]
    return [F.col("r.request_id").alias("request_id"),
            token_col(pepper, F.col("r.subject_mmsi")).alias("subject_token"),
            _ts("requested_at").alias("requested_at"), F.col("r.status").alias("status"),
            _ts("completed_at").alias("completed_at")]


def latest_changes(bronze_batch: DataFrame, table: str, pepper: str) -> DataFrame:
    schema = f"before STRUCT<{ROW_SCHEMAS[table]}>, after STRUCT<{ROW_SCHEMAS[table]}>, op STRING, ts_ms BIGINT"
    src_key, _ = KEYS[table]
    env = (bronze_batch.filter(F.col("payload").isNotNull())
           .withColumn("e", F.from_json("payload", schema))
           .filter(F.col("e.op").isin("c", "u", "r", "d"))
           .withColumn("r", F.when(F.col("e.op") == "d", F.col("e.before")).otherwise(F.col("e.after"))))
    w = Window.partitionBy(F.col(f"r.{src_key}")).orderBy(F.col("e.ts_ms").desc(), F.col("kafka_offset").desc())
    return (env.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
            .select(F.col("e.op").alias("op"), F.col("e.ts_ms").alias("source_ts_ms"), *project(table, pepper)))


def apply_cdc(spark, bronze_batch: DataFrame, table: str, pepper: str) -> int:
    from delta.tables import DeltaTable

    _, key = KEYS[table]
    ch = latest_changes(bronze_batch, table, pepper)
    cols = [c for c in ch.columns if c != "op"]
    (DeltaTable.forPath(spark, SILVER[table].path).alias("t")
     .merge(ch.alias("s"), f"t.{key} = s.{key}")
     .whenMatchedDelete(condition="s.op = 'd'")
     .whenMatchedUpdate(condition="s.op <> 'd' AND s.source_ts_ms >= t.source_ts_ms",
                        set={c: f"s.{c}" for c in cols})
     .whenNotMatchedInsert(condition="s.op <> 'd'", values={c: f"s.{c}" for c in cols})
     .execute())
    return ch.count()


def cdc_batch(spark, table: str, pepper: str) -> Callable:
    def _fn(batch_df: DataFrame, batch_id: int) -> None:
        n = apply_cdc(spark, batch_df, table, pepper)
        log.info("silver_cdc %s batch %s: %d keys applied", table, batch_id, n)
    return _fn


def start_silver_cdc(spark, table: str, pepper: str, trigger="10 seconds", available_now=False,
                     checkpoint: str | None = None):
    w = (spark.readStream.format("delta").option("skipChangeCommits", "true")
         .load(BRONZE[f"portops_cdc_{table}"].path)
         .writeStream.queryName(f"silver_cdc_{table}").foreachBatch(cdc_batch(spark, table, pepper))
         .option("checkpointLocation", checkpoint or f"{lakehouse_root()}/_checkpoints/silver_cdc_{table}"))
    w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime=trigger)
    return w.start()
