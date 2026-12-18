"""T5.2 / T5.5 — Gold batch layer for a window of hours [--from, --to): exact hourly KPIs, G1 transits by direction,
congestion index, batch anomalies (position jumps, loitering). Idempotent: every write is a MERGE scoped to the window
(rows that no longer exist are deleted), so re-running an interval gives an identical content hash.

spark-submit .../batch/gold_batch.py --from 2026-11-18T10:00 --to 2026-11-18T20:00     (default: all Silver hours)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
import uuid
from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from straitwatch.common.config import load_config
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import BRONZE, GOLD, SILVER, create_all
from straitwatch.streaming.gold_rt import merge_anomalies
from straitwatch.transforms import kpis
from straitwatch.transforms.anomalies import loitering, position_jumps

HOURLY_COLS = ["hour_ts", "zone_id", "ship_type_group", "msgs", "vessels", "avg_sog_kn", "transits_eb", "transits_wb"]


def content_hash(df: DataFrame, cols: list[str]) -> str:
    rows = sorted(tuple("" if v is None else (round(v, 9) if isinstance(v, float) else str(v)) for v in r)
                  for r in df.select(*cols).collect())
    return hashlib.sha256(json.dumps(rows, default=str).encode()).hexdigest()[:16]


def ports(spark) -> list[tuple[float, float]]:
    p = spark.read.format("delta").load(BRONZE["ref_ports"].path).select(
        F.get_json_object("payload", "$.lat").cast("double").alias("lat"),
        F.get_json_object("payload", "$.lon").cast("double").alias("lon")).dropna()
    return [(r.lat, r.lon) for r in p.collect()]


def window_bounds(spark, a) -> tuple[datetime, datetime]:
    if a.from_ and a.to:
        bounds = []
        for value in (a.from_, a.to):
            bound = datetime.fromisoformat(value.removesuffix("Z") + "+00:00" if value.endswith("Z") else value)
            if bound.tzinfo is not None:
                bound = bound.astimezone(timezone.utc).replace(tzinfo=None)
            bounds.append(bound)
        return bounds[0], bounds[1]
    r = (spark.read.format("delta").load(SILVER["ais_position"].path)
         .agg(F.date_trunc("hour", F.min("event_ts")).alias("lo"),
              (F.date_trunc("hour", F.max("event_ts")) + F.expr("INTERVAL 1 HOUR")).alias("hi")).first())
    return r.lo, r.hi


def run(spark, t0: datetime, t1: datetime, serving=None) -> dict:
    from delta.tables import DeltaTable

    aoi, thr = load_config("aoi"), load_config("thresholds")
    gate = aoi["gates"][thr["transits"]["gate"]]
    in_win = (F.col("event_ts") >= F.lit(t0)) & (F.col("event_ts") < F.lit(t1))
    silver = spark.read.format("delta").load(SILVER["ais_position"].path)
    # 1 h of context before the window so crossings / sessions spanning the boundary are seen
    ctx = silver.filter((F.col("event_ts") >= F.lit(t0) - F.expr("INTERVAL 1 HOUR")) & (F.col("event_ts") < F.lit(t1)))
    ctx.persist()
    run_id = f"{datetime.utcnow():%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
    hr_win = f"t.hour_ts >= TIMESTAMP'{t0}' AND t.hour_ts < TIMESTAMP'{t1}'"
    try:
        # --- transits (one row per crossing) ------------------------------------------------------------------
        traj = kpis.one_report_per_instant(ctx)  # strict per-vessel order for trajectory rules
        cr = kpis.gate_crossings(traj, gate, thr["transits"]["max_gap_min"]).filter(
            (F.col("cross_ts") >= F.lit(t0)) & (F.col("cross_ts") < F.lit(t1)))
        (DeltaTable.forPath(spark, GOLD["transits"].path).alias("t")
         .merge(cr.alias("s"), "t.vessel_token = s.vessel_token AND t.cross_ts = s.cross_ts")
         .whenNotMatchedInsertAll()
         .whenNotMatchedBySourceDelete(condition=f"t.cross_ts >= TIMESTAMP'{t0}' AND t.cross_ts < TIMESTAMP'{t1}'")
         .execute())
        # --- exact hourly KPIs + transits ---------------------------------------------------------------------
        hourly = (kpis.batch_hourly(ctx.filter(in_win))
                  .join(kpis.hourly_transits(cr), ["hour_ts", *kpis.KEYS], "full")
                  .fillna(0, subset=["msgs", "vessels", "transits_eb", "transits_wb"])
                  .withColumn("batch_run_id", F.lit(run_id)).withColumn("computed_at", F.current_timestamp()))
        keys = " AND ".join(f"t.{k} = s.{k}" for k in ["hour_ts", *kpis.KEYS])
        changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in HOURLY_COLS[3:])
        (DeltaTable.forPath(spark, GOLD["traffic_hourly_batch"].path).alias("t")
         .merge(hourly.alias("s"), keys)
         .whenMatchedUpdateAll(condition=changed).whenNotMatchedInsertAll()
         .whenNotMatchedBySourceDelete(condition=hr_win).execute())
        # --- congestion (baseline over all history, rows written for the window) -----------------------------
        c = thr["congestion"]
        cong = (kpis.congestion(silver, c["zone"], c["stopped_sog_kn"], c["baseline_quantile"])
                .filter((F.col("hour_ts") >= F.lit(t0)) & (F.col("hour_ts") < F.lit(t1)))
                .withColumn("computed_at", F.current_timestamp()))
        (DeltaTable.forPath(spark, GOLD["congestion_hourly"].path).alias("t")
         .merge(cong.alias("s"), "t.hour_ts = s.hour_ts")
         .whenMatchedUpdateAll().whenNotMatchedInsertAll()
         .whenNotMatchedBySourceDelete(condition=hr_win).execute())
        # --- anomalies (batch rules) ---------------------------------------------------------------------------
        a = thr["anomalies"]
        zones = aoi["zones"]
        ev = position_jumps(traj, a["jump_max_kn"], a["jump_min_nm"]).unionByName(
            loitering(traj, ports(spark), zones["tanger_med_approach"], a["loiter_max_sog_kn"],
                      a["loiter_min_minutes"], a["loiter_port_radius_nm"], a["max_gap_min"]))
        n_anom = merge_anomalies(spark, ev.filter(in_win), "batch", serving, window=(t0, t1))

        out = spark.read.format("delta").load(GOLD["traffic_hourly_batch"].path).filter(
            (F.col("hour_ts") >= F.lit(t0)) & (F.col("hour_ts") < F.lit(t1)))
        agg = out.agg(F.sum("msgs"), F.sum("transits_eb"), F.sum("transits_wb")).first()
        return {"window": [str(t0), str(t1)], "hours": out.select("hour_ts").distinct().count(), "rows": out.count(),
                "msgs": agg[0], "transits_eb": agg[1], "transits_wb": agg[2], "anomalies_batch": n_anom,
                "congestion_hours": cong.count(), "content_hash": content_hash(out, HOURLY_COLS)}
    finally:
        ctx.unpersist()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="from_")
    ap.add_argument("--to")
    ap.add_argument("--no-serving", action="store_true")
    a = ap.parse_args()
    spark = get_spark("gold-batch")
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")
    create_all(spark, GOLD)
    serving = None
    if not a.no_serving:
        from straitwatch.common.pg import ServingDB
        serving = ServingDB()
    t0, t1 = window_bounds(spark, a)
    s = time.time()
    res = run(spark, t0, t1, serving)
    res["seconds"] = round(time.time() - s)
    print("GOLD_BATCH", json.dumps(res, default=str))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
