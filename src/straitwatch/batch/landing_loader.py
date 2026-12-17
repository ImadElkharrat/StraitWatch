"""T3.3 — batch loads into Bronze (landing → Bronze), idempotent per file.

  reference   data/reference/*.csv + config/aoi.yaml → bronze.ref_mid_flag / ref_ports / ref_zones  (full snapshot)
  recordings  data/recordings/**/*.ndjson.gz          → bronze.ais_raw (source = 'recording')
  dma         data/landing/dma/*.csv|*.zip              → bronze.ais_history_dk (S5, ADR-002, region = 'denmark')

Idempotency: each file is written with Delta txnAppId = '<loader>:<file name>' and txnVersion = 0, so re-running
the loader never duplicates a file. Files modified less than --min-age-s ago are skipped (the recorder's open hour).

spark-submit .../batch/landing_loader.py reference|recordings|dma [--root /landing]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import zipfile
from pathlib import Path

import yaml
from pyspark.sql import functions as F

from straitwatch.common.config import read_secret
from straitwatch.common.hashing import token_col
from straitwatch.common.logging import get_logger
from straitwatch.common.optout import drop_optout, load_tokens
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import BRONZE, DMA_COLS, create_table

log = get_logger("landing_loader")


def _ready(paths: list[Path], min_age_s: float) -> list[Path]:
    now = time.time()
    return [p for p in sorted(paths) if now - p.stat().st_mtime >= min_age_s]


def _append_once(df, table_key: str, app_id: str) -> None:
    (df.write.format("delta").mode("append")
     .option("txnAppId", app_id).option("txnVersion", 0)
     .save(BRONZE[table_key].path))


def load_reference(spark, root: Path, config_dir: Path) -> dict:
    now = F.current_timestamp()
    out = {}
    for key in ("ref_mid_flag", "ref_ports", "ref_zones"):
        create_table(spark, BRONZE[key])
    mid = (spark.read.option("header", True).csv(str(root / "reference" / "mid_flags.csv"))
           .select(F.lpad("mid", 3, "0").alias("mid"), "country",
                   F.lit("mid_flags.csv").alias("source_file"), now.alias("ingest_ts")))
    mid.write.format("delta").mode("overwrite").save(BRONZE["ref_mid_flag"].path)
    out["ref_mid_flag"] = mid.count()
    # ports: keep each raw line as JSON payload (lossless; schema applied in Silver)
    ports_files = [p for p in (root / "reference").glob("*.csv") if p.name in ("ports_strait.csv", "wpi.csv")]
    ports = None
    for p in ports_files:
        d = (spark.read.option("header", True).csv(str(p))
             .select(F.to_json(F.struct("*")).alias("payload"), F.lit(p.name).alias("source_file"),
                     now.alias("ingest_ts")))
        ports = d if ports is None else ports.unionByName(d)
    ports.write.format("delta").mode("overwrite").save(BRONZE["ref_ports"].path)
    out["ref_ports"] = ports.count()
    aoi = yaml.safe_load((config_dir / "aoi.yaml").read_text(encoding="utf-8"))
    rows = [("ingest_bbox", "bbox", json.dumps(aoi["ingest_bbox"])), ("aoi", "bbox", json.dumps(aoi["aoi"]["bbox"]))]
    rows += [(g, "gate", json.dumps(v)) for g, v in aoi["gates"].items()]
    rows += [(z, v["type"], json.dumps(v)) for z, v in aoi["zones"].items()]
    zones = (spark.createDataFrame(rows, "zone_id string, zone_type string, definition string")
             .withColumn("source_file", F.lit("config/aoi.yaml")).withColumn("ingest_ts", now))
    zones.write.format("delta").mode("overwrite").save(BRONZE["ref_zones"].path)
    out["ref_zones"] = zones.count()
    return out


def load_recordings(spark, root: Path, pepper: str, min_age_s: float, optout: list[str] | None = None) -> dict:
    t = BRONZE["ais_raw"]
    create_table(spark, t)
    files = _ready(list((root / "recordings").rglob("*.ndjson.gz")), min_age_s)
    loaded = {r.source_file for r in spark.read.format("delta").load(t.path)
              .filter(F.col("source") == "recording").select("source_file").distinct().collect()}
    stats = {"files_seen": len(files), "files_loaded": 0, "rows": 0, "skipped_already_loaded": 0,
             "truncated_files_salvaged": 0}
    for f in files:
        if f.name in loaded:
            stats["skipped_already_loaded"] += 1
            continue
        lines, truncated = read_gzip_lines(f)
        stats["truncated_files_salvaged"] += truncated
        if not lines:
            continue
        mmsi = F.get_json_object("value", "$.MetaData.MMSI")
        df = (spark.createDataFrame([(x,) for x in lines], "value string")
              .select(F.col("value").alias("payload"), F.lit("recording").alias("source"),
                      F.lit(None).cast("string").alias("kafka_key"), F.lit(None).cast("string").alias("kafka_topic"),
                      F.lit(None).cast("int").alias("kafka_partition"),
                      F.lit(None).cast("bigint").alias("kafka_offset"),
                      F.lit(None).cast("timestamp").alias("kafka_ts"),
                      F.current_timestamp().alias("ingest_ts"), F.current_date().alias("ingest_date"),
                      token_col(pepper, mmsi).alias("mmsi_token"), F.lit(f.name).alias("source_file")))
        _append_once(drop_optout(df, optout or []), "ais_raw", f"recordings:{f.name}")
        stats["files_loaded"] += 1
        stats["rows"] += len(lines)
    return stats


def read_gzip_lines(path: Path) -> tuple[list[str], int]:
    """Hourly recordings are small; read them on the driver so a file cut by a crash (no gzip trailer) is salvaged
    up to the last complete line instead of failing the whole job. Returns (lines, 1 if truncated else 0)."""
    import gzip
    import zlib

    lines: list[str] = []
    try:
        with gzip.open(path, "rt", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if line.endswith("\n"):
                    lines.append(line.rstrip("\n"))
        return lines, 0
    except (EOFError, OSError, zlib.error):  # cut file (no trailer) or corrupted block after a crash
        log.warning("truncated gzip %s: salvaged %d lines", path.name, len(lines))
        return lines, 1


def _dma_csvs(root: Path) -> list[Path]:
    d = root / "dma"
    for z in sorted(d.glob("*.zip")):  # unzip once, next to the archive
        with zipfile.ZipFile(z) as zf:
            for name in zf.namelist():
                if name.endswith(".csv") and not (d / name).exists():
                    log.info("unzipping %s/%s", z.name, name)
                    zf.extract(name, d)
    return sorted(d.glob("*.csv"))


def load_dma(spark, root: Path, pepper: str, min_age_s: float, optout: list[str] | None = None) -> dict:
    t = BRONZE["ais_history_dk"]
    create_table(spark, t)
    stats = {}
    files = _ready(_dma_csvs(root), min_age_s)
    if not files:  # a wrong mount must not look like success
        raise FileNotFoundError(f"no DMA archive (*.zip / *.csv) in {root / 'dma'}")
    for f in files:
        raw = spark.read.option("header", True).csv(str(f))  # all columns as strings (lossless)
        if len(raw.columns) != len(DMA_COLS):
            raise ValueError(f"{f.name}: {len(raw.columns)} columns, expected {len(DMA_COLS)} (README of the archive)")
        df = (raw.toDF(*DMA_COLS)
              .withColumn("region", F.lit("denmark")).withColumn("source", F.lit("dma_history"))
              .withColumn("source_file", F.lit(f.name)).withColumn("ingest_ts", F.current_timestamp())
              .withColumn("ingest_date", F.current_date()).withColumn("mmsi_token", token_col(pepper, "mmsi")))
        _append_once(drop_optout(df, optout or []), "ais_history_dk", f"dma:{f.name}")
        stats[f.name] = spark.read.format("delta").load(t.path).filter(F.col("source_file") == f.name).count()
    return stats


def optout_list() -> list[str]:
    """Opposition list (GDPR Art. 21), read once per run. SERVING_PG_HOST=none only in unit tests."""
    return [] if os.environ.get("SERVING_PG_HOST") == "none" else load_tokens()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=["reference", "recordings", "dma"])
    ap.add_argument("--root", default=os.environ.get("LANDING_ROOT", "/landing"))
    ap.add_argument("--config-dir", default=os.environ.get("STRAITWATCH_ROOT", "/opt/app") + "/config")
    ap.add_argument("--min-age-s", type=float, default=300)
    a = ap.parse_args()
    spark = get_spark(f"landing-{a.what}")
    # streaming already auto-compacts these tables; a second auto-compaction from a batch writer races with it
    # (ConcurrentDeleteReadException in the post-commit hook, risk R7) → batch jobs leave compaction to maintenance
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")
    root = Path(a.root)
    t0 = time.time()
    if a.what == "reference":
        res = load_reference(spark, root, Path(a.config_dir))
    elif a.what == "recordings":
        res = load_recordings(spark, root, read_secret("pepper"), a.min_age_s, optout_list())
    else:
        res = load_dma(spark, root, read_secret("pepper"), a.min_age_s, optout_list())
    print("LOADED", a.what, json.dumps(res), f"in {time.time() - t0:.0f}s")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
