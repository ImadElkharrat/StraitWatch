"""T6.2 — build gold.eta_training_set for one region (features + minutes_to_gate label + time-based split).

spark-submit .../ml/build_training_set.py --region denmark|gibraltar
"""
from __future__ import annotations

import argparse
import json
import sys

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from straitwatch.common.config import load_config
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import BRONZE, GOLD_ML, SILVER, create_all
from straitwatch.transforms.features import (
    CAT_FEATURES,
    NUM_FEATURES,
    STATIC_FEATURES,
    add_gate_features,
    add_gate_label,
    dma_ship_type_group,
)
from straitwatch.transforms.kpis import one_report_per_instant


def region_gate(region: str) -> dict:
    g = load_config("ml")["regions"][region]["gate"]
    return load_config("aoi")["gates"][g["from_aoi"]] if "from_aoi" in g else g


def statics(spark, region: str) -> DataFrame:
    if region == "gibraltar":
        return (spark.read.format("delta").load(SILVER["ais_static"].path).filter("is_current")
                .select("vessel_token", F.col("ship_type_group").alias("stg"), "length_m", "draught_m"))
    num = lambda c: F.expr(f"try_cast({c} as double)")  # noqa: E731 — DMA columns are raw strings
    return (spark.read.format("delta").load(BRONZE["ais_history_dk"].path)
            .groupBy(F.col("mmsi_token").alias("vessel_token"))
            .agg(F.max(F.when(F.col("ship_type").isNotNull() & (F.col("ship_type") != "Undefined"),
                              F.col("ship_type"))).alias("ship_type"),
                 F.max(num("length")).alias("length_m"), F.max(num("draught")).alias("draught_m"))
            .select("vessel_token", dma_ship_type_group(F.col("ship_type")).alias("stg"), "length_m", "draught_m"))


def build(spark, region: str) -> DataFrame:
    cfg = load_config("ml")
    gate, lab, scope, split = region_gate(region), cfg["label"], cfg["scope"], cfg["split"]
    # pre-filter to a box of max_dist_nm (+10 %) around the gate: the label and the scope only concern vessels near
    # the gate, so the per-vessel window functions run on a fraction of the region (dev machine, ADR-006)
    import math
    r_nm = scope["max_dist_nm"] * 1.1
    lat_c = (gate["lat_min"] + gate["lat_max"]) / 2
    dlon = r_nm / (60 * math.cos(math.radians(lat_c)))
    box = (F.col("lon").between(gate["lon"] - dlon, gate["lon"] + dlon)
           & F.col("lat").between(gate["lat_min"] - r_nm / 60, gate["lat_max"] + r_nm / 60))
    pos = one_report_per_instant(spark.read.format("delta").load(SILVER[cfg["regions"][region]["silver"]].path)
                                 .filter(box & F.col("sog_kn").isNotNull() & F.col("cog_deg").isNotNull()))
    df = add_gate_label(add_gate_features(pos, gate), gate, lab["max_gap_min"], lab["max_horizon_min"])
    df = (df.filter(F.col("minutes_to_gate").isNotNull()
                    & (F.col("closing_speed_kn") > scope["min_closing_kn"])
                    & (F.col("dist_to_gate_nm") <= scope["max_dist_nm"]))
          .join(statics(spark, region), "vessel_token", "left")
          .withColumn("ship_type_group", F.coalesce("stg", "ship_type_group", F.lit("UNKNOWN"))))
    # time-based split by crossing time: rank the crossings, oldest → train, then valid, newest → test
    crossings = df.select("trip_id", "cross_ts").distinct()
    w = Window.orderBy("cross_ts", "trip_id")
    crossings = crossings.withColumn("q", F.percent_rank().over(w)).withColumn(
        "split", F.when(F.col("q") < split["train"], "train")
        .when(F.col("q") < split["train"] + split["valid"], "valid").otherwise("test"))
    return (df.join(crossings.select("trip_id", "cross_ts", "split"), ["trip_id", "cross_ts"])
            .select(F.lit(region).alias("region"), "vessel_token", "trip_id", "event_ts", "cross_ts",
                    "minutes_to_gate", *NUM_FEATURES, *STATIC_FEATURES, *CAT_FEATURES, "split"))


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--region", default="denmark", choices=["denmark", "gibraltar"])
    a = ap.parse_args()
    spark = get_spark(f"eta-training-set-{a.region}")
    create_all(spark, GOLD_ML)
    ts = build(spark, a.region)
    t = GOLD_ML["eta_training_set"]
    ts.write.format("delta").mode("overwrite").option("replaceWhere", f"region = '{a.region}'").save(t.path)
    out = spark.read.format("delta").load(t.path).filter(F.col("region") == a.region)
    version = spark.sql(f"DESCRIBE HISTORY delta.`{t.path}`").agg(F.max("version")).first()[0]
    res = {"region": a.region, "rows": out.count(), "crossings": out.select("trip_id", "cross_ts").distinct().count(),
           "by_split": {r.split: r["count"] for r in out.groupBy("split").count().collect()},
           "delta_version": version,
           "label_minutes": out.agg(F.min("minutes_to_gate"), F.avg("minutes_to_gate"), F.max("minutes_to_gate"))
           .first().asDict()}
    print("TRAINING_SET", json.dumps(res, default=str))
    spark.stop()
    return 0 if res["rows"] else 1


if __name__ == "__main__":
    sys.exit(main())
