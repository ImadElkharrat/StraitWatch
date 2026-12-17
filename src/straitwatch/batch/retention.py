"""T7.4 / T9.3 — retention policy (config/retention.yaml): delete rows older than the policy per layer.
--dry-run only counts (what WOULD be deleted). Physical removal happens at the next VACUUM (maintenance)."""
from __future__ import annotations

import argparse
import json
import sys

import yaml
from pyspark.sql import functions as F

from straitwatch.common.config import project_root
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import BRONZE, GOLD, SILVER


def rules(ret: dict) -> list[tuple]:
    """(table, date column, interval SQL)"""
    b = f"INTERVAL {ret['bronze_days']} DAYS"
    s = f"INTERVAL {ret['silver_months']} MONTHS"
    g = f"INTERVAL {ret['gold_months']} MONTHS"
    q = f"INTERVAL {ret['quarantine_days']} DAYS"
    out = [(BRONZE[k], "ingest_date", b) for k in ("ais_raw", "ais_history_dk", "weather_marine_raw",
                                                   "portops_cdc_vessel_registry", "portops_cdc_port_calls",
                                                   "portops_cdc_erasure_requests")]
    out += [(SILVER["ais_position"], "event_date", s), (SILVER["ais_position_dk"], "event_date", s),
            (SILVER["ais_quarantine"], "quarantine_date", q)]
    out += [(GOLD[k], c, g) for k, c in (("traffic_minute_rt", "minute_ts"), ("traffic_hourly_rt", "hour_ts"),
                                        ("traffic_hourly_batch", "hour_ts"), ("anomaly_events", "event_ts"))]
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--apply", action="store_true", help="explicit opposite of --dry-run (DAG templating)")
    a = ap.parse_args()
    ret = yaml.safe_load((project_root() / "config" / "retention.yaml").read_text(encoding="utf-8"))
    spark = get_spark("retention")
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")
    report = {}
    for t, col, interval in rules(ret):
        cond = f"{col} < current_date() - {interval}"
        n = spark.read.format("delta").load(t.path).filter(F.expr(cond)).count()
        if n and not a.dry_run:
            spark.sql(f"DELETE FROM delta.`{t.path}` WHERE {cond}")
        report[t.name] = {"policy": f"{col} older than {interval}", "rows": n,
                          "action": "would delete" if a.dry_run else ("deleted" if n else "nothing")}
    # identity vault (PostgreSQL): identities of vessels not seen for `silver_months` (same horizon as Silver)
    from straitwatch.common.pg import ServingDB

    srv = ServingDB()
    cond = "last_seen < (now() AT TIME ZONE 'utc') - make_interval(months => %s)"
    with srv.conn.cursor() as cur:
        cur.execute(f"SELECT count(*) FROM vault.vessel_identity WHERE {cond}", (ret["silver_months"],))
        n = cur.fetchone()[0]
        if n and not a.dry_run:
            cur.execute(f"DELETE FROM vault.vessel_identity WHERE {cond}", (ret["silver_months"],))
    report["vault.vessel_identity"] = {"policy": f"last_seen older than {ret['silver_months']} months", "rows": n,
                                       "action": "would delete" if a.dry_run else ("deleted" if n else "nothing")}
    print("RETENTION", json.dumps({"dry_run": a.dry_run, "tables": report}))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
