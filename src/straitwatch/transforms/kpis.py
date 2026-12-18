"""WP5 — KPI business logic shared by the speed and batch layers (plan D5, §1.4).

- hour/minute buckets and grouping keys (identical in both layers → comparable in reconciliation)
- gate crossings ("transits") at G1 by direction, with the interpolated crossing latitude inside the gate
- congestion: stopped vessels in the Tanger Med approach vs a p90 baseline of the same hour-of-week
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

KEYS = ["zone_id", "ship_type_group"]


def hour_ts(col="event_ts"):
    return F.date_trunc("hour", F.col(col))


def one_report_per_instant(pos: DataFrame) -> DataFrame:
    """Trajectory logic needs a strict order per vessel: two reports at the same second (different positions, hence
    different msg_ids — e.g. two receivers' rounding) are reduced to one, deterministically (smallest msg_id).
    KPI message counts keep all rows; only crossings and anomaly rules use this."""
    w = Window.partitionBy("vessel_token", "event_ts").orderBy("msg_id")
    return pos.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def batch_hourly(pos: DataFrame) -> DataFrame:
    """Exact hourly KPIs (batch layer): msgs, exact distinct vessels, average speed."""
    return (pos.groupBy(hour_ts().alias("hour_ts"), *KEYS)
            .agg(F.count("*").alias("msgs"), F.countDistinct("vessel_token").alias("vessels"),
                 F.avg("sog_kn").alias("avg_sog_kn")))


def gate_crossings(pos: DataFrame, gate: dict, max_gap_min: float) -> DataFrame:
    """One row per crossing of the meridian gate: vessel_token, cross_ts, direction EB/WB, cross_lat, zone/type.

    A crossing = two consecutive reports of the same vessel (gap < max_gap_min) on both sides of gate['lon'],
    with the linearly interpolated latitude inside [lat_min, lat_max]. EB = eastbound (lon increases)."""
    w = Window.partitionBy("vessel_token").orderBy("event_ts")
    g = float(gate["lon"])
    d = (pos.select("vessel_token", "event_ts", "lat", "lon", *KEYS)
         .withColumn("lon_prev", F.lag("lon").over(w)).withColumn("lat_prev", F.lag("lat").over(w))
         .withColumn("ts_prev", F.lag("event_ts").over(w)))
    gap_ok = (F.col("event_ts").cast("long") - F.col("ts_prev").cast("long")) < max_gap_min * 60
    eb = (F.col("lon_prev") < g) & (F.col("lon") >= g)
    wb = (F.col("lon_prev") > g) & (F.col("lon") <= g)
    frac = (F.lit(g) - F.col("lon_prev")) / (F.col("lon") - F.col("lon_prev"))
    cross_lat = F.col("lat_prev") + frac * (F.col("lat") - F.col("lat_prev"))
    return (d.filter(F.col("ts_prev").isNotNull() & gap_ok & (eb | wb))
            .withColumn("cross_lat", cross_lat)
            .filter(F.col("cross_lat").between(gate["lat_min"], gate["lat_max"]))
            .select("vessel_token", F.col("event_ts").alias("cross_ts"),
                    F.when(eb, "EB").otherwise("WB").alias("direction"), "cross_lat", *KEYS))


def hourly_transits(crossings: DataFrame) -> DataFrame:
    return (crossings.groupBy(hour_ts("cross_ts").alias("hour_ts"), *KEYS)
            .agg(F.sum((F.col("direction") == "EB").cast("int")).alias("transits_eb"),
                 F.sum((F.col("direction") == "WB").cast("int")).alias("transits_wb")))


def congestion(pos: DataFrame, zone: str, stopped_sog_kn: float, quantile: float) -> DataFrame:
    """Per hour: distinct stopped vessels in `zone`; baseline = quantile of the same hour-of-week over history."""
    stopped = (pos.filter((F.col("zone_id") == zone) & (F.col("sog_kn") < stopped_sog_kn))
               .groupBy(hour_ts().alias("hour_ts")).agg(F.countDistinct("vessel_token").alias("stopped_vessels")))
    how = (F.dayofweek("hour_ts") - 1) * 24 + F.hour("hour_ts")
    base = (stopped.withColumn("hour_of_week", how).groupBy("hour_of_week")
            .agg(F.percentile_approx("stopped_vessels", quantile).alias("baseline")))
    return (stopped.withColumn("hour_of_week", how).join(base, "hour_of_week", "left")
            .withColumn("congestion_index",
                        F.when(F.col("baseline") > 0, F.col("stopped_vessels") / F.col("baseline")))
            .select("hour_ts", "stopped_vessels", F.col("baseline").cast("double").alias("baseline_p90"),
                    "congestion_index"))
