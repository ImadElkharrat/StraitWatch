"""T4.3 / T4.4 / T4.6 — Silver AIS: one processing function per micro-batch, used by the streaming query AND by the
batch backfill (plan D5, B3). Steps for a Bronze batch:

  statics   → silver.ais_static (SCD2) + vault.vessel_identity (PostgreSQL, restricted)
  positions → parse → clean → in-batch dedupe → quality gate → good: insert-only MERGE on msg_id
                                                             → bad:  silver.ais_quarantine (reasons + payload)
  one dq row per batch → gold.dq_results (+ ops.dq_results)

Quality gate: streaming = Great Expectations on a pandas micro-batch (failing msg_ids decide);
batch = the identical Spark rules decide row by row and GX validates the whole DataFrame (SUMMARY counts).
"""
from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from straitwatch.common.config import lakehouse_root, load_config
from straitwatch.common.logging import get_logger
from straitwatch.common.tables import GOLD_DQ, SILVER
from straitwatch.transforms.clean_ais import (
    MMSI_RE,
    SILVER_POSITION_COLS,
    clean_positions,
    parse_event_ts,
    ship_type_group,
)
from straitwatch.transforms.parse_ais import parse_positions, parse_statics

log = get_logger("silver")
STATIC_ATTRS = ["imo", "ship_type", "length_m", "beam_m", "draught_m", "destination", "declared_eta"]


@dataclass
class Ctx:
    spark: object
    pepper: str
    zones: dict
    gate: object = None              # PandasGate (stream) or SparkGate (batch)
    serving: object = None           # ServingDB or None (tests)
    target: str = "ais_position"     # SILVER key
    parse_fn: Callable = parse_positions
    run_kind: str = "stream"
    extra_cols: dict = None          # e.g. {"region": "denmark"}


def zones() -> dict:
    return load_config("aoi")["zones"]


def _merge_retry(fn, attempts: int = 4) -> None:
    """Delta optimistic concurrency: retry on conflicts with the streaming writer (risk R7)."""
    for i in range(attempts):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001 — Delta raises Py4J-wrapped concurrent-modification errors
            if "Concurrent" not in str(e) or i == attempts - 1:
                raise
            log.warning("delta conflict, retry %d: %s", i + 1, str(e)[:120])
            time.sleep(2 * (i + 1))


# ------------------------------------------------------------------ statics (T4.6)
def process_statics(ctx: Ctx, bronze: DataFrame) -> int:
    from delta.tables import DeltaTable

    from straitwatch.common.hashing import token_col

    st = (parse_statics(bronze)
          .withColumn("event_ts", parse_event_ts())
          .filter(F.col("mmsi").rlike(MMSI_RE) & F.col("event_ts").isNotNull())
          .withColumn("vessel_token", token_col(ctx.pepper, "mmsi")))
    st.persist()
    try:
        if ctx.serving is not None:  # identity → vault only (names / call signs never reach Silver)
            ident = (st.groupBy("vessel_token", "mmsi")
                     .agg(F.max("imo").alias("imo"), F.max("name").alias("name"),
                          F.max("callsign").alias("callsign"), F.max("event_ts").alias("seen")).collect())
            ctx.serving.upsert_vault([(r.vessel_token, int(r.mmsi), r.imo, r.name, r.callsign, r.seen) for r in ident])
        typed = st.filter(F.col("ship_type").isNotNull() | F.col("imo").isNotNull() | F.col("length_m").isNotNull())
        w = Window.partitionBy("vessel_token").orderBy(F.col("event_ts").desc())
        upd = (typed.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
               .select("vessel_token", *STATIC_ATTRS, F.col("event_ts").alias("valid_from"))
               .withColumn("ship_type_group", ship_type_group("ship_type"))
               .withColumn("static_hash", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("~"))
                                                                    for c in STATIC_ATTRS]), 256)))
        n = upd.count()
        if n == 0:
            return 0
        tgt = DeltaTable.forPath(ctx.spark, SILVER["ais_static"].path)
        cur = tgt.toDF().filter("is_current").select("vessel_token", F.col("static_hash").alias("cur_hash"),
                                                     F.col("valid_from").alias("cur_from"))
        # SCD2: rows whose attributes changed are inserted as new versions (merge_key NULL never matches)
        changed = (upd.join(cur, "vessel_token")
                   .filter((F.col("static_hash") != F.col("cur_hash")) & (F.col("valid_from") > F.col("cur_from")))
                   .drop("cur_hash", "cur_from").withColumn("merge_key", F.lit(None).cast("string")))
        staged = upd.withColumn("merge_key", F.col("vessel_token")).unionByName(changed)
        ins = {c: f"s.{c}" for c in ["vessel_token", *STATIC_ATTRS, "ship_type_group", "static_hash", "valid_from"]}
        ins.update({"valid_to": "CAST(NULL AS TIMESTAMP)", "is_current": "true", "updated_ts": "current_timestamp()"})
        _merge_retry(lambda: (
            tgt.alias("t").merge(staged.alias("s"), "t.vessel_token = s.merge_key AND t.is_current")
            .whenMatchedUpdate(condition="t.static_hash <> s.static_hash AND s.valid_from > t.valid_from",
                               set={"is_current": "false", "valid_to": "s.valid_from",
                                    "updated_ts": "current_timestamp()"})
            .whenNotMatchedInsert(values=ins).execute()))
        return n
    finally:
        st.unpersist()


# ------------------------------------------------------------------ positions (T4.3 / T4.4)
def _quarantine(ctx: Ctx, bad: DataFrame) -> None:
    q = bad.select(
        "msg_id",
        F.concat_ws("/", "kafka_topic", "kafka_partition", "kafka_offset", "source_file").alias("bronze_ref"),
        "mmsi_token", "dq_reasons", "msg_type", "source", "payload",
        F.current_timestamp().alias("quarantined_ts"), F.current_date().alias("quarantine_date"))
    q.write.format("delta").mode("append").save(SILVER["ais_quarantine"].path)


def _write_dq(ctx: Ctx, row: dict) -> None:
    ctx.spark.createDataFrame([row], schema=GOLD_DQ["dq_results"].ddl).write.format("delta").mode("append") \
        .save(GOLD_DQ["dq_results"].path)
    if ctx.serving is not None:
        ctx.serving.insert_dq(row)


def process_positions(ctx: Ctx, bronze: DataFrame, batch_id: int | None = None) -> dict:
    from delta.tables import DeltaTable

    target = SILVER[ctx.target]
    cleaned = clean_positions(ctx.parse_fn(bronze), ctx.pepper, ctx.zones)
    for k, v in (ctx.extra_cols or {}).items():
        cleaned = cleaned.withColumn(k, F.lit(v))
    # in-batch dedupe: the same message relayed by several receivers / sources
    cleaned = cleaned.dropDuplicates(["msg_id"]).persist()
    try:
        checked = cleaned.count()
        if ctx.run_kind == "stream":
            # GX decides: failing msg_ids (+ parse errors, which never reach GX)
            res = ctx.gate.validate(cleaned.filter("parse_ok"))
            gx_fail = res.failing
            if gx_fail:
                ids = ctx.spark.createDataFrame(list(gx_fail.items()), "msg_id string, gx_reasons array<string>")
                cleaned2 = cleaned.join(F.broadcast(ids), "msg_id", "left")
            else:
                cleaned2 = cleaned.withColumn("gx_reasons", F.lit(None).cast("array<string>"))
            flagged = cleaned2.withColumn(
                "dq_reasons", F.when(~F.col("parse_ok"), F.array(F.lit("parse_error"))).otherwise(F.col("gx_reasons")))
            is_bad = F.coalesce(F.size("dq_reasons") > 0, F.lit(False))
        else:
            # batch: identical Spark rules decide per row; GX validates the DataFrame (SUMMARY) for the report
            res = ctx.gate.validate(cleaned.filter("parse_ok"), checked_rows=checked) if ctx.gate else None
            flagged = cleaned
            is_bad = F.size("dq_reasons") > 0
        bad = flagged.filter(is_bad)
        good = flagged.filter(~is_bad)

        # ship_type_group denormalised from the latest static data ("UNKNOWN" if not seen yet)
        static_cur = (ctx.spark.read.format("delta").load(SILVER["ais_static"].path).filter("is_current")
                      .select("vessel_token", F.col("ship_type_group").alias("stg")))
        good = (good.join(F.broadcast(static_cur), "vessel_token", "left")
                .withColumn("ship_type_group", F.coalesce("stg", F.lit("UNKNOWN"))))
        cols = SILVER_POSITION_COLS + list((ctx.extra_cols or {}).keys())
        good = good.select(*cols)

        n_bad = bad.count()
        if n_bad:
            _quarantine(ctx, bad)
        dates = [r.event_date for r in good.select("event_date").distinct().collect()]
        if dates:
            in_dates = ", ".join(f"DATE'{d}'" for d in dates)
            _merge_retry(lambda: (
                DeltaTable.forPath(ctx.spark, target.path).alias("t")
                .merge(good.alias("s"), f"t.event_date IN ({in_dates}) AND t.msg_id = s.msg_id")
                .whenNotMatchedInsertAll().execute()))  # insert-only: duplicates across batches are ignored
        stats = {"checked": checked, "quarantined": n_bad, "merged_candidates": checked - n_bad}
        if res is not None:
            _write_dq(ctx, res.dq_row(layer="silver", table=target.name, run_kind=ctx.run_kind, batch_id=batch_id,
                                      failed_rows=n_bad))
            stats["gx_failed_expectations"] = sorted(set(res.failed_expectations))
            stats["gx_unexpected_counts"] = res.unexpected_counts
        return stats
    finally:
        cleaned.unpersist()


def apply_optout(ctx: Ctx, bronze: DataFrame) -> DataFrame:
    """Defence in depth: Bronze rows of opposed subjects (e.g. written just before the request) never reach Silver,
    the vault or Gold. No serving DB (unit tests) → no list."""
    if ctx.serving is None:
        return bronze
    from straitwatch.common.optout import drop_optout, load_tokens

    return drop_optout(bronze, load_tokens(ctx.serving))


# ------------------------------------------------------------------ streaming query
def silver_ais_batch(ctx: Ctx) -> Callable:
    def _fn(batch_df: DataFrame, batch_id: int) -> None:
        batch_df = apply_optout(ctx, batch_df)
        batch_df.persist()
        try:
            n_static = process_statics(ctx, batch_df)
            stats = process_positions(ctx, batch_df, batch_id)
            log.info("silver_ais batch %s: statics=%s %s", batch_id, n_static, stats)
            if ctx.serving is not None:  # T7.5 heartbeat (Airflow sensor + Grafana alert when stale)
                ctx.serving.heartbeat("silver_ais", batch_id, stats["checked"])
        finally:
            batch_df.unpersist()
    return _fn


def start_silver_ais(ctx: Ctx, trigger="10 seconds", available_now=False, checkpoint: str | None = None):
    from straitwatch.common.tables import BRONZE

    w = (ctx.spark.readStream.format("delta").option("skipChangeCommits", "true")  # OPTIMIZE/erasure-safe (§5.5)
         .option("maxFilesPerTrigger", 50).load(BRONZE["ais_raw"].path)
         .writeStream.queryName("silver_ais").foreachBatch(silver_ais_batch(ctx))
         .option("checkpointLocation", checkpoint or f"{lakehouse_root()}/_checkpoints/silver_ais"))
    w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime=trigger)
    return w.start()
