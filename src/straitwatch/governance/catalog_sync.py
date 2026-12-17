"""T9.1 — catalogue sync: the table registry (common/tables.py) is the source of truth for owner, description,
PII level and column tags; this job writes them onto the physical Delta tables (TBLPROPERTIES + column comments),
so any engine or catalogue reading the tables (Spark Thrift / Superset, OpenMetadata on the test machine) sees them.

  --dry-run : list the differences          --apply : write them          (idempotent)
"""
from __future__ import annotations

import argparse
import json
import sys

from straitwatch.common.spark import get_spark
from straitwatch.common.tables import ALL_TABLES, column_tags


def wanted(t) -> dict:
    tags = column_tags(t)
    return {**t.properties(),
            "straitwatch.pii_columns": ",".join(c for c, v in tags.items() if v == "PII"),
            "straitwatch.pseudonymous_columns": ",".join(c for c, v in tags.items() if v == "Pseudonymous")}


def esc(v: str) -> str:
    return v.replace("\\", "\\\\").replace("'", "\\'")


def main() -> int:
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--dry-run", action="store_true")
    g.add_argument("--apply", action="store_true")
    a = ap.parse_args()
    from delta.tables import DeltaTable

    spark = get_spark("catalog_sync")
    report, missing = {}, []
    for t in ALL_TABLES.values():
        if not DeltaTable.isDeltaTable(spark, t.path):
            missing.append(t.name)
            continue
        current = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES delta.`{t.path}`").collect()}
        diff = {k: v for k, v in wanted(t).items() if current.get(k) != v}
        schema_cols = {f.name: (f.metadata or {}).get("comment") for f in spark.read.format("delta").load(t.path)
                       .schema.fields}
        col_diff = {c: f"[{tag}]" for c, tag in column_tags(t).items()
                    if c in schema_cols and not (schema_cols[c] or "").startswith(f"[{tag}]")}
        if a.apply:
            if diff:
                props = ", ".join(f"'{k}' = '{esc(v)}'" for k, v in diff.items())
                spark.sql(f"ALTER TABLE delta.`{t.path}` SET TBLPROPERTIES ({props})")
            for c, comment in col_diff.items():
                spark.sql(f"ALTER TABLE delta.`{t.path}` ALTER COLUMN {c} COMMENT '{comment}'")
        if diff or col_diff:
            report[t.name] = {"properties": sorted(diff), "column_tags": col_diff}
    out = {"dry_run": a.dry_run, "tables_checked": len(ALL_TABLES) - len(missing), "missing_on_disk": missing,
           "changed" if a.apply else "would_change": report}
    print("CATALOG_SYNC", json.dumps(out))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
