"""T5.5 — anomaly rules (plan §1.4), shared by batch and speed layers. Each returns rows of the anomaly-event contract:
event_id, type, severity, vessel_token, event_ts, lat, lon, details (JSON string).
event_id is deterministic (type | vessel | start time) → MERGE on event_id is idempotent.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from straitwatch.common.geo import haversine_nm

EVENT_COLS = ["event_id", "type", "severity", "vessel_token", "event_ts", "lat", "lon", "details"]


def _event_id(type_: str, start_col: str):
    return F.sha2(F.concat_ws("|", F.lit(type_), F.col("vessel_token"), F.col(start_col).cast("string")), 256)


def position_jumps(pos: DataFrame, max_kn: float, min_nm: float) -> DataFrame:
    """POSITION_JUMP: implied speed between two consecutive reports above max_kn (and distance above GPS jitter)."""
    w = Window.partitionBy("vessel_token").orderBy("event_ts")
    d = (pos.select("vessel_token", "event_ts", "lat", "lon")
         .withColumn("lat_p", F.lag("lat").over(w)).withColumn("lon_p", F.lag("lon").over(w))
         .withColumn("ts_p", F.lag("event_ts").over(w))
         .withColumn("dt_h", (F.col("event_ts").cast("double") - F.col("ts_p").cast("double")) / 3600.0)
         .withColumn("dist_nm", haversine_nm("lat_p", "lon_p", "lat", "lon")))
    j = d.filter(F.col("ts_p").isNotNull() & (F.col("dist_nm") >= min_nm)
                 & ((F.col("dt_h") <= 0) | (F.col("dist_nm") / F.col("dt_h") > max_kn)))
    return j.select(
        _event_id("POSITION_JUMP", "event_ts").alias("event_id"), F.lit("POSITION_JUMP").alias("type"),
        F.lit("medium").alias("severity"), "vessel_token", "event_ts", "lat", "lon",
        F.to_json(F.struct(F.round("dist_nm", 2).alias("dist_nm"),
                           F.round(F.when(F.col("dt_h") > 0, F.col("dist_nm") / F.col("dt_h")), 1)
                           .alias("implied_kn"), F.col("ts_p").cast("string").alias("prev_ts"))).alias("details"))


def loitering(pos: DataFrame, ports: list[tuple[float, float]], anchorage: dict, max_sog: float, min_minutes: float,
              port_radius_nm: float, max_gap_min: float) -> DataFrame:
    """LOITERING: a session of consecutive slow reports (SOG < max_sog, gaps < max_gap_min) lasting >= min_minutes,
    outside every port circle and outside the anchorage zone. One event per session (at its start)."""
    near = F.lit(False)
    for lat, lon in ports:
        near = near | (haversine_nm("lat", "lon", lat, lon) <= port_radius_nm)
    near = near | (haversine_nm("lat", "lon", anchorage["lat"], anchorage["lon"]) <= anchorage["radius_nm"])
    slow = pos.filter((F.col("sog_kn") < max_sog) & ~near).select("vessel_token", "event_ts", "lat", "lon")
    w = Window.partitionBy("vessel_token").orderBy("event_ts")
    s = (slow.withColumn("gap_s", F.col("event_ts").cast("long") - F.lag("event_ts").over(w).cast("long"))
         .withColumn("new_session", F.when(F.col("gap_s").isNull() | (F.col("gap_s") > max_gap_min * 60), 1)
                     .otherwise(0))
         .withColumn("session", F.sum("new_session").over(w.rowsBetween(Window.unboundedPreceding, 0))))
    sess = (s.groupBy("vessel_token", "session")
            .agg(F.min("event_ts").alias("start_ts"), F.max("event_ts").alias("end_ts"), F.count("*").alias("n"),
                 F.first("lat").alias("lat"), F.first("lon").alias("lon"))
            .withColumn("minutes", (F.col("end_ts").cast("long") - F.col("start_ts").cast("long")) / 60.0)
            .filter(F.col("minutes") >= min_minutes))
    return sess.select(
        _event_id("LOITERING", "start_ts").alias("event_id"), F.lit("LOITERING").alias("type"),
        F.lit("low").alias("severity"), "vessel_token", F.col("start_ts").alias("event_ts"), "lat", "lon",
        F.to_json(F.struct(F.round("minutes", 1).alias("minutes"), "n",
                           F.col("end_ts").cast("string").alias("end_ts"))).alias("details"))


def ais_silence(last_pos: DataFrame, now_col, silence_min: float, min_sog: float) -> DataFrame:
    """AIS_SILENCE: last report older than silence_min while the vessel was moving faster than min_sog.
    (Coverage holes also cause silences: severity 'low', reviewed by the watch officer.)"""
    age_min = (now_col.cast("long") - F.col("event_ts").cast("long")) / 60.0
    return (last_pos.filter((age_min >= silence_min) & (F.col("sog_kn") > min_sog))
            .select(_event_id("AIS_SILENCE", "event_ts").alias("event_id"), F.lit("AIS_SILENCE").alias("type"),
                    F.lit("low").alias("severity"), "vessel_token", "event_ts", "lat", "lon",
                    F.to_json(F.struct(F.round(age_min, 1).alias("silent_min"), "sog_kn")).alias("details")))
