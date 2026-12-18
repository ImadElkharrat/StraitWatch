"""T5.4 — Lambda reconciliation (plan §5.4, ADR-007).

1. boundary: hours [watermark, new_watermark) are final when clock >= H + 1 h + lateness allowance
   (clock = newest event time in Silver by default, so a replay behaves like live; --clock wall for production)
2. batch layer recomputes those hours exactly (gold_batch.run)
3. compare speed vs batch per hour → gold.reconciliation_audit (+ ops.reconciliation):
     msgs / vessels : |d| <= ok → OK ; speed below batch → WARN (late data dropped by the watermark, expected) ;
                      speed above batch beyond warn → FAIL (the batch layer lost data)
     served_msgs    : unified view after the run vs batch → must be OK (the served delta returns to 0)
4. advance the watermark only if no FAIL.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta

from pyspark.sql import functions as F

from straitwatch.batch import gold_batch
from straitwatch.common.config import lakehouse_root, load_config, project_root
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import GOLD, SILVER, create_all


def status(metric: str, speed: float, batch: float, thr: dict) -> tuple[str, float | None, str]:
    if not batch:
        return ("OK", None, "no batch rows") if not speed else ("FAIL", None, "speed rows without batch rows")
    d = (speed - batch) / batch
    t = thr["msgs" if metric in ("msgs", "served_msgs") else "vessels"]
    if abs(d) <= t["ok"]:
        return "OK", d, ""
    if d < 0:
        return "WARN", d, "speed below batch: late data dropped by the watermark (expected Lambda behaviour)"
    if d <= t["warn"]:
        return "WARN", d, "speed slightly above batch"
    return "FAIL", d, "speed above batch: data missing in the batch layer"


def unified(spark):
    sql = (project_root() / "sql" / "gold" / "unified_view.sql").read_text(encoding="utf-8")
    return spark.sql(sql.replace("{root}", lakehouse_root()))


def read_watermark(spark) -> datetime | None:
    r = (spark.read.format("delta").load(GOLD["batch_state"].path).filter("layer = 'batch'")
         .agg(F.max("watermark_ts")).first()[0])
    return r


def write_watermark(spark, ts: datetime) -> None:
    from delta.tables import DeltaTable

    df = spark.createDataFrame([("batch", ts)], "layer string, watermark_ts timestamp").withColumn(
        "updated_at", F.current_timestamp())
    (DeltaTable.forPath(spark, GOLD["batch_state"].path).alias("t").merge(df.alias("s"), "t.layer = s.layer")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def per_hour(df, value_col: str, t0, t1):
    return {r.hour_ts: r.v for r in df.filter((F.col("hour_ts") >= F.lit(t0)) & (F.col("hour_ts") < F.lit(t1)))
            .groupBy("hour_ts").agg(F.sum(value_col).alias("v")).collect()}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lateness-min", type=float, help="override (demo: 0)")
    ap.add_argument("--clock", choices=["event", "wall"], default="event")
    ap.add_argument("--no-serving", action="store_true")
    a = ap.parse_args()
    thr = load_config("thresholds")["reconciliation"]
    lateness = timedelta(minutes=a.lateness_min if a.lateness_min is not None else thr["lateness_allowance_min"])
    spark = get_spark("reconcile")
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")
    create_all(spark, GOLD)
    serving = None
    if not a.no_serving:
        from straitwatch.common.pg import ServingDB
        serving = ServingDB()
    silver = spark.read.format("delta").load(SILVER["ais_position"].path)
    span = silver.agg(F.min("event_ts").alias("lo"), F.max("event_ts").alias("hi")).first()
    clock = span.hi if a.clock == "event" else datetime.utcnow()
    wm = read_watermark(spark) or span.lo.replace(minute=0, second=0, microsecond=0)
    new_wm = (clock - lateness - timedelta(hours=1)).replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
    if new_wm <= wm:
        print("RECONCILE", json.dumps({"watermark": str(wm), "clock": str(clock), "note": "no final hour yet"}))
        return 0

    batch_res = gold_batch.run(spark, wm, new_wm, serving)
    rt = spark.read.format("delta").load(GOLD["traffic_hourly_rt"].path)
    bt = spark.read.format("delta").load(GOLD["traffic_hourly_batch"].path)
    s_msgs, b_msgs = per_hour(rt, "msgs", wm, new_wm), per_hour(bt, "msgs", wm, new_wm)
    s_ves, b_ves = per_hour(rt, "vessels_approx", wm, new_wm), per_hour(bt, "vessels", wm, new_wm)
    run_ts = datetime.utcnow()
    rows = []
    for h in sorted(set(b_msgs) | set(s_msgs)):
        pairs = (("msgs", s_msgs.get(h, 0), b_msgs.get(h, 0)), ("vessels", s_ves.get(h, 0), b_ves.get(h, 0)))
        for metric, s, b in pairs:
            st, d, note = status(metric, float(s or 0), float(b or 0), thr)
            rows.append((run_ts, h, h + timedelta(hours=1), metric, float(s or 0), float(b or 0), d, st, note))
    fail = any(r[7] == "FAIL" for r in rows)
    if not fail:
        write_watermark(spark, new_wm)
    served = per_hour(unified(spark), "msgs", wm, new_wm)
    for h in sorted(b_msgs):
        st, d, note = status("served_msgs", float(served.get(h, 0)), float(b_msgs[h]), thr)
        rows.append((run_ts, h, h + timedelta(hours=1), "served_msgs", float(served.get(h, 0)), float(b_msgs[h]), d,
                     st, note or "unified view serves the batch value"))
    audit = spark.createDataFrame(rows, schema=GOLD["reconciliation_audit"].ddl)
    audit.write.format("delta").mode("append").save(GOLD["reconciliation_audit"].path)
    if serving is not None:
        serving.upsert("ops.reconciliation", audit.columns, ["window_start", "metric", "run_ts"],
                       [tuple(r) for r in audit.collect()])
    summary = {}
    for r in rows:
        summary.setdefault(r[3], {}).setdefault(r[7], 0)
        summary[r[3]][r[7]] += 1
    print("RECONCILE", json.dumps({"window": [str(wm), str(new_wm)], "clock": str(clock),
                                   "watermark_advanced": not fail, "audit": summary,
                                   "batch": {k: batch_res[k] for k in ("msgs", "content_hash")}}, default=str))
    spark.stop()
    return 1 if fail else 0


if __name__ == "__main__":
    sys.exit(main())
