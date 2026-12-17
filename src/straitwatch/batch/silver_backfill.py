"""T4.3 — Silver batch backfill with the SAME functions as the streaming query (plan D5).

  gibraltar   bronze.ais_raw        → silver.ais_position     (rebuild / reprocessing, plan §5.5)
  dma         bronze.ais_history_dk → silver.ais_position_dk  (S5 archive, ADR-002)
Quality: identical Spark rules decide row by row; Great Expectations validates the DataFrame (SUMMARY, SparkGate).

spark-submit .../batch/silver_backfill.py dma [--ingest-date 2026-11-18] [--no-gx]
"""
from __future__ import annotations

import argparse
import json
import sys
import time

from pyspark.sql import functions as F

from straitwatch.common.config import read_secret
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import BRONZE, GOLD_DQ, SILVER, create_all
from straitwatch.streaming.silver import Ctx, apply_optout, process_positions, process_statics, zones
from straitwatch.transforms.parse_ais import parse_dma_positions, parse_positions


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("source", choices=["gibraltar", "dma"])
    ap.add_argument("--ingest-date", help="only this Bronze ingest_date (default: all)")
    ap.add_argument("--dma-hour", help="dma only: process one hour of the archive, e.g. 00 (dev machine slice)")
    ap.add_argument("--no-gx", action="store_true", help="skip the GX SUMMARY validation (rules still apply)")
    ap.add_argument("--no-serving", action="store_true", help="do not write vault / ops tables (tests)")
    a = ap.parse_args()
    spark = get_spark(f"silver-backfill-{a.source}")
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")  # R7: compaction left to maintenance
    create_all(spark, SILVER)
    create_all(spark, GOLD_DQ)
    gate = None
    if not a.no_gx:
        from straitwatch.quality.runner import SparkGate
        gate = SparkGate()
    serving = None
    if not a.no_serving:
        from straitwatch.common.pg import ServingDB
        serving = ServingDB()
    pepper = read_secret("pepper")
    src = BRONZE["ais_raw" if a.source == "gibraltar" else "ais_history_dk"]
    bronze = spark.read.format("delta").load(src.path)
    if a.ingest_date:
        bronze = bronze.filter(F.col("ingest_date") == a.ingest_date)
    if a.dma_hour and a.source == "dma":  # DMA timestamp 'dd/MM/yyyy HH:mm:ss' → hour = chars 12-13
        bronze = bronze.filter(F.substring("timestamp", 12, 2) == a.dma_hour)
    ctx = Ctx(spark, pepper, zones(), gate=gate, serving=serving, run_kind="batch",
              target="ais_position" if a.source == "gibraltar" else "ais_position_dk",
              parse_fn=parse_positions if a.source == "gibraltar" else parse_dma_positions,
              extra_cols=None if a.source == "gibraltar" else {"region": "denmark"})
    bronze = apply_optout(ctx, bronze)   # opposition list (GDPR Art. 21)
    t0 = time.time()
    stats = {}
    if a.source == "gibraltar":
        stats["statics"] = process_statics(ctx, bronze)
    stats.update(process_positions(ctx, bronze, batch_id=None))
    stats["seconds"] = round(time.time() - t0)
    print("SILVER_BACKFILL", a.source, json.dumps(stats, default=str))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
