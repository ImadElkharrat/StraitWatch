"""T6.2 — ETA-to-gate features and label (plan B6). Shared by training (batch) and scoring (streaming, P1).

Features use the CURRENT report only (+ vessel static data): no feature looks at future reports.
The label (minutes until the vessel crosses the gate meridian) is computed within one TRIP: consecutive reports of a
vessel with gaps < max_gap_min. A position is never labelled with a crossing that happens after a coverage gap.
"""
from __future__ import annotations

import math

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

NUM_FEATURES = ["dist_to_gate_nm", "sog_kn", "closing_speed_kn", "naive_eta_min", "lat_offset_nm",
                "cog_sin", "cog_cos", "hour_sin", "hour_cos"]
STATIC_FEATURES = ["length_m", "draught_m"]
CAT_FEATURES = ["ship_type_group", "direction"]


def add_gate_features(df: DataFrame, gate: dict) -> DataFrame:
    lon_g = float(gate["lon"])
    lat_mid = (float(gate["lat_min"]) + float(gate["lat_max"])) / 2
    target_brg = F.when(F.col("lon") < lon_g, F.lit(90.0)).otherwise(F.lit(270.0))  # east or west to reach it
    rad = math.pi / 180
    return (df
            .withColumn("dist_to_gate_nm", F.abs(F.col("lon") - F.lit(lon_g)) * 60 * F.cos(F.radians("lat")))
            .withColumn("closing_speed_kn", F.col("sog_kn") * F.cos(F.radians(F.col("cog_deg") - target_brg)))
            .withColumn("naive_eta_min", F.when(F.col("closing_speed_kn") > 0.1,
                                                F.col("dist_to_gate_nm") / F.col("closing_speed_kn") * 60))
            .withColumn("lat_offset_nm", (F.col("lat") - F.lit(lat_mid)) * 60)
            .withColumn("cog_sin", F.sin(F.col("cog_deg") * rad)).withColumn("cog_cos", F.cos(F.col("cog_deg") * rad))
            .withColumn("hour_sin", F.sin(F.hour("event_ts") * 2 * math.pi / 24))
            .withColumn("hour_cos", F.cos(F.hour("event_ts") * 2 * math.pi / 24))
            .withColumn("direction", F.when(F.col("lon") < lon_g, F.lit("EB")).otherwise(F.lit("WB"))))


def add_trip_id(df: DataFrame, max_gap_min: float) -> DataFrame:
    w = Window.partitionBy("vessel_token").orderBy("event_ts")
    gap = F.col("event_ts").cast("long") - F.lag("event_ts").over(w).cast("long")
    new = F.when(gap.isNull() | (gap > max_gap_min * 60), 1).otherwise(0)
    return (df.withColumn("_new_trip", new)
            .withColumn("trip_id", F.concat_ws("#", "vessel_token",
                                               F.sum("_new_trip").over(w.rowsBetween(Window.unboundedPreceding, 0))
                                               .cast("string")))
            .drop("_new_trip"))


def add_gate_label(df: DataFrame, gate: dict, max_gap_min: float, max_horizon_min: float) -> DataFrame:
    """Adds trip_id, cross_ts (next crossing in the same trip, inside the gate span) and minutes_to_gate.
    Rows without a crossing ahead in their trip get NULL (dropped from training, kept for scoring)."""
    lon_g = float(gate["lon"])
    t = add_trip_id(df, max_gap_min)
    w = Window.partitionBy("trip_id").orderBy("event_ts")
    lon_p, lat_p = F.lag("lon").over(w), F.lag("lat").over(w)
    crossed = (((lon_p < lon_g) & (F.col("lon") >= lon_g)) | ((lon_p > lon_g) & (F.col("lon") <= lon_g)))
    cross_lat = lat_p + (F.lit(lon_g) - lon_p) / (F.col("lon") - lon_p) * (F.col("lat") - lat_p)
    t = t.withColumn("is_cross", F.coalesce(crossed & cross_lat.between(gate["lat_min"], gate["lat_max"]),
                                            F.lit(False)))
    fwd = w.rowsBetween(Window.currentRow, Window.unboundedFollowing)
    t = (t.withColumn("cross_ts", F.min(F.when(F.col("is_cross"), F.col("event_ts"))).over(fwd))
         .withColumn("minutes_to_gate", (F.col("cross_ts").cast("double") - F.col("event_ts").cast("double")) / 60))
    return t.withColumn("minutes_to_gate", F.when(F.col("minutes_to_gate").between(0, max_horizon_min),
                                                  F.col("minutes_to_gate")))


def dma_ship_type_group(text_col):
    """DMA 'Ship type' text → the same groups as clean_ais.ship_type_group (AIS numeric codes)."""
    c = F.lower(F.coalesce(text_col, F.lit("")))
    return (F.when(c.contains("cargo"), "CARGO").when(c.contains("tanker"), "TANKER")
            .when(c.contains("passenger"), "PASSENGER").when(c.contains("fishing"), "FISHING")
            .when(c.contains("tug") | c.contains("towing"), "TUG").when(c.contains("high speed"), "HIGH_SPEED")
            .when(c.contains("sailing") | c.contains("pleasure"), "PLEASURE")
            .when(c.isin("pilot", "sar", "law enforcement", "port tender", "anti-pollution", "medical"), "SERVICE")
            .when(c.isin("", "undefined"), "UNKNOWN").otherwise("OTHER"))
