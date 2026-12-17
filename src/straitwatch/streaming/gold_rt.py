"""T5.1 / T5.5 — speed layer (plan B4, §5.6): Silver positions → Gold real-time tables (+ PostgreSQL rt.* for Grafana).

gold_rt_minute   1-min windows,  watermark 2 min,  approx distinct vessels, update mode → MERGE
gold_rt_hourly   1-hour windows, watermark 10 min, idem
last_position    latest report per vessel (MERGE only if newer) + AIS_SILENCE scan on the event-time clock
The clock of the silence scan is the newest event time seen (not the wall clock), so a replay behaves like live.
"""
from __future__ import annotations

from collections.abc import Callable

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from straitwatch.common.config import lakehouse_root, load_config
from straitwatch.common.logging import get_logger
from straitwatch.common.tables import GOLD, SILVER
from straitwatch.transforms.anomalies import EVENT_COLS, ais_silence
from straitwatch.transforms.kpis import KEYS

log = get_logger("gold_rt")
LAST_COLS = ["vessel_token", "ship_type_group", "zone_id", "lat", "lon", "sog_kn", "cog_deg", "heading_deg",
             "event_ts"]


def _silver_stream(spark):
    return (spark.readStream.format("delta").option("skipChangeCommits", "true")
            .load(SILVER["ais_position"].path))


def _start(df_writer, name: str, trigger: str, available_now: bool, checkpoint: str | None):
    w = df_writer.queryName(name).option("checkpointLocation",
                                         checkpoint or f"{lakehouse_root()}/_checkpoints/{name}")
    w = w.trigger(availableNow=True) if available_now else w.trigger(processingTime=trigger)
    return w.start()


def windowed_agg(src: DataFrame, size: str, watermark: str, rsd: float, ts_name: str, with_max: bool) -> DataFrame:
    aggs = [F.count("*").alias("msgs"), F.approx_count_distinct("vessel_token", rsd).alias("vessels_approx"),
            F.avg("sog_kn").alias("avg_sog_kn")]
    if with_max:
        aggs.append(F.max("sog_kn").alias("max_sog_kn"))
    return (src.withWatermark("event_ts", watermark)
            .groupBy(F.window("event_ts", size).alias("w"), *KEYS).agg(*aggs)
            .select(F.col("w.start").alias(ts_name), *KEYS, *[a for a in
                    ["msgs", "vessels_approx", "avg_sog_kn"] + (["max_sog_kn"] if with_max else [])]))


def _merge_agg(spark, table_key: str, ts_name: str, serving=None, pg_table: str | None = None) -> Callable:
    from delta.tables import DeltaTable

    def _fn(df: DataFrame, batch_id: int) -> None:
        df = df.withColumn("updated_at", F.current_timestamp())
        cond = f"t.{ts_name} = s.{ts_name} AND " + " AND ".join(f"t.{k} = s.{k}" for k in KEYS)
        # update mode delivers the window's running total → upsert (not add)
        (DeltaTable.forPath(spark, GOLD[table_key].path).alias("t").merge(df.alias("s"), cond)
         .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
        if serving is not None and pg_table:
            cols = df.columns
            serving.upsert(pg_table, cols, [ts_name, *KEYS], [tuple(r) for r in df.collect()])
    return _fn


def start_gold_rt_minute(spark, thr: dict, serving=None, trigger="10 seconds", available_now=False, checkpoint=None):
    sl = thr["speed_layer"]
    agg = windowed_agg(_silver_stream(spark), "1 minute", sl["minute_watermark"], sl["hll_rsd"], "minute_ts", True)
    w = agg.writeStream.outputMode("update").foreachBatch(
        _merge_agg(spark, "traffic_minute_rt", "minute_ts", serving, "rt.kpi_minute"))
    return _start(w, "gold_rt_minute", trigger, available_now, checkpoint)


def start_gold_rt_hourly(spark, thr: dict, trigger="30 seconds", available_now=False, checkpoint=None):
    sl = thr["speed_layer"]
    agg = windowed_agg(_silver_stream(spark), "1 hour", sl["hourly_watermark"], sl["hll_rsd"], "hour_ts", False)
    w = agg.writeStream.outputMode("update").foreachBatch(_merge_agg(spark, "traffic_hourly_rt", "hour_ts"))
    return _start(w, "gold_rt_hourly", trigger, available_now, checkpoint)


def merge_anomalies(spark, events: DataFrame, layer: str, serving=None, window: tuple | None = None) -> int:
    """Insert new events (idempotent on event_id). With `window` (batch layer): events of this layer inside the window
    that the rules no longer produce are deleted — a corrected rule cleans its own past false positives."""
    from delta.tables import DeltaTable

    ev = (events.select(*EVENT_COLS).dropDuplicates(["event_id"])  # a MERGE does not dedupe its source
          .withColumn("status", F.lit("OPEN")).withColumn("detected_ts", F.current_timestamp())
          .withColumn("layer", F.lit(layer))).persist()
    try:
        n = ev.count()
        m = (DeltaTable.forPath(spark, GOLD["anomaly_events"].path).alias("t")
             .merge(ev.alias("s"), "t.event_id = s.event_id").whenNotMatchedInsertAll())
        if window is not None:
            m = m.whenNotMatchedBySourceDelete(
                condition=f"t.layer = '{layer}' AND t.event_ts >= TIMESTAMP'{window[0]}' "
                          f"AND t.event_ts < TIMESTAMP'{window[1]}'")
        if n or window is not None:
            m.execute()
        if serving is not None:
            if window is not None:
                serving.execute("DELETE FROM rt.anomaly_feed WHERE layer = %s AND event_ts >= %s AND event_ts < %s",
                                (layer, window[0], window[1]))
            serving.upsert("rt.anomaly_feed", ev.columns, ["event_id"], [tuple(r) for r in ev.collect()])
        return n
    finally:
        ev.unpersist()


def last_position_batch(spark, thr: dict, serving=None) -> Callable:
    from delta.tables import DeltaTable

    a = thr["anomalies"]

    def _fn(df: DataFrame, batch_id: int) -> None:
        w = Window.partitionBy("vessel_token").orderBy(F.col("event_ts").desc())
        latest = (df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").select(*LAST_COLS)
                  .withColumn("updated_at", F.current_timestamp())).persist()
        try:
            (DeltaTable.forPath(spark, GOLD["vessel_last_position"].path).alias("t")
             .merge(latest.alias("s"), "t.vessel_token = s.vessel_token")
             .whenMatchedUpdateAll(condition="s.event_ts > t.event_ts").whenNotMatchedInsertAll().execute())
            if serving is not None:
                rows = [tuple(r) for r in latest.collect()]
                serving.upsert("rt.vessel_last_position", latest.columns, ["vessel_token"], rows)
        finally:
            latest.unpersist()
        allpos = spark.read.format("delta").load(GOLD["vessel_last_position"].path)
        clock = allpos.agg(F.max("event_ts")).first()[0]
        if clock is not None:
            n = merge_anomalies(spark, ais_silence(allpos, F.lit(clock), a["silence_min"], a["silence_min_sog_kn"]),
                                "speed", serving)
            log.info("last_position batch %s: silence events=%s (event-time clock %s)", batch_id, n, clock)
        if serving is not None:
            serving.heartbeat("gold_rt_last_position", batch_id, 0)
    return _fn


def start_last_position(spark, thr: dict, serving=None, trigger="10 seconds", available_now=False, checkpoint=None):
    w = _silver_stream(spark).writeStream.foreachBatch(last_position_batch(spark, thr, serving))
    return _start(w, "gold_rt_last_position", trigger, available_now, checkpoint)


def thresholds() -> dict:
    return load_config("thresholds")
