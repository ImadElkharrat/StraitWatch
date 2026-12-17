"""T3.4 — Delta maintenance: OPTIMIZE (compaction), retention-aware VACUUM, governance properties re-applied.

spark-submit .../batch/maintenance.py [--layer bronze] [--vacuum-hours 168] [--dry-run]
Prints the number of data files before/after per table. Safe while streaming runs: OPTIMIZE only rewrites files
(no data change); streaming readers of Bronze use skipChangeCommits (plan §5.5) and appends never conflict with it.
"""
from __future__ import annotations

import argparse
import sys

import yaml

from straitwatch.common.config import project_root
from straitwatch.common.logging import get_logger
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import BRONZE, GOLD, GOLD_DQ, GOLD_ML, SILVER, create_table

log = get_logger("maintenance")
LAYERS = {"bronze": BRONZE, "silver": SILVER, "gold": {**GOLD, **GOLD_DQ, **GOLD_ML}}


def num_files(spark, path: str) -> int:
    return spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first().numFiles


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--layer", default="bronze", choices=list(LAYERS))
    ap.add_argument("--vacuum-hours", type=float, default=None, help="default: config/retention.yaml")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--tables", help="comma-separated table keys of the layer (default: all), e.g. ais_position")
    a = ap.parse_args()
    ret = yaml.safe_load((project_root() / "config" / "retention.yaml").read_text(encoding="utf-8"))
    vacuum_hours = a.vacuum_hours if a.vacuum_hours is not None else ret["vacuum_retain_hours"]
    spark = get_spark("maintenance")
    print(f"{'table':34s} {'files_before':>12s} {'after_optimize':>14s} {'after_vacuum':>12s}")
    only = set(a.tables.split(",")) if a.tables else None
    for key, t in LAYERS[a.layer].items():
        if only and key not in only:
            continue
        create_table(spark, t)  # also re-applies governance properties
        before = num_files(spark, t.path)
        if a.dry_run:
            print(f"{t.name:34s} {before:>12d}  (dry-run)")
            continue
        spark.sql(f"OPTIMIZE delta.`{t.path}`")
        after_opt = num_files(spark, t.path)  # active files in the latest snapshot
        spark.sql(f"VACUUM delta.`{t.path}` RETAIN {vacuum_hours} HOURS")
        print(f"{t.name:34s} {before:>12d} {after_opt:>14d} {'vacuumed':>12s}")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
