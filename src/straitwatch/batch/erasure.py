"""T9.3 — GDPR erasure through CDC (plan B11). Driven by silver.erasure_requests (fed by Debezium from portops).

For each request in PENDING / IN_PROGRESS (in Silver, i.e. received through CDC):
  1. raw MMSI read from the source request (portops.erasure_requests, privileged job only) → request IN_PROGRESS
  2. evidence BEFORE: rows per table + the data files that contain the subject
  3. source system: DELETE port_calls / vessel_registry rows (→ Debezium 'd' events → Silver MERGE deletes)
  4. lakehouse: DELETE in every Delta table carrying vessel_token / mmsi_token (discovered from the table
     registry, so a new table cannot be forgotten) + Bronze CDC envelopes whose before/after/key holds the MMSI
  5. serving DB: rt.vessel_last_position, rt.anomaly_feed, then the identity vault (vault.vessel_identity)
  6. REORG … APPLY (PURGE) (deletion vectors) + VACUUM RETAIN <erasure.vacuum_retain_hours> HOURS
  7. evidence AFTER: counts = 0, old files physically gone, DESCRIBE HISTORY shows the DELETE
  8. request DONE + completed_at in the source (flows back to Silver by CDC); audit rows in ops.erasure_audit
The subject's token is put on the opposition list (vault.subject_optout) before step 3: ingestion and Silver drop
every new message of the subject, so a vessel that keeps transmitting is not re-ingested (Art. 21).

A "sweep" re-purges every target table for requests DONE in the last `erasure.sweep_days`: the 'd' events produced at
step 3 carry a before-image and may land in Bronze after the job (CDC lag).

  --dry-run  : steps 1–2 only (what WOULD be erased)        --apply : everything
  --verify   : re-check that every DONE subject has 0 rows left (used by the DAG after --apply)
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone

import yaml
from pyspark.sql import functions as F

from straitwatch.common.config import project_root, read_secret
from straitwatch.common.logging import get_logger
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import BRONZE, SILVER, token_tables

log = get_logger("erasure")
CDC_WITH_MMSI = ("portops_cdc_vessel_registry", "portops_cdc_port_calls")


def cdc_condition(mmsi: int) -> str:
    """Bronze CDC envelope rows that mention the subject (after, before or the Kafka key)."""
    m = int(mmsi)   # integer only → no SQL injection through the request
    return (f"get_json_object(payload, '$.after.mmsi') = '{m}' OR get_json_object(payload, '$.before.mmsi') = '{m}'"
            f" OR get_json_object(kafka_key, '$.mmsi') = '{m}'")


def _exists(spark, path: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path)


def targets(spark, token: str, mmsi: int) -> list[dict]:
    out = []
    for t, col in token_tables():
        if _exists(spark, t.path):
            out.append({"table": t.name, "path": t.path, "where": f"{col} = '{token}'"})
    for k in CDC_WITH_MMSI:
        t = BRONZE[k]
        if _exists(spark, t.path):
            out.append({"table": t.name, "path": t.path, "where": cdc_condition(mmsi)})
    return out


def snapshot(spark, tg: dict) -> dict:
    df = spark.read.format("delta").load(tg["path"]).filter(F.expr(tg["where"]))
    files = [r[0] for r in df.select(F.col("_metadata.file_path")).distinct().collect()]
    return {"rows": df.count(), "files": sorted(files)}


def local_path(uri: str) -> str:
    return uri.removeprefix("file://").removeprefix("file:")


def pg_ops():
    import psycopg2

    c = psycopg2.connect(host=os.environ.get("OPS_PG_HOST", "pg-ops"), port=5432, user="ops", dbname="portops",
                         password=read_secret("pg_ops_password"))
    c.autocommit = True
    return c


def serving():
    from straitwatch.common.pg import ServingDB

    return ServingDB()


def pending(spark, statuses=("PENDING", "IN_PROGRESS")) -> list[dict]:
    p = SILVER["erasure_requests"].path
    if not _exists(spark, p):
        return []
    rows = spark.read.format("delta").load(p).filter(F.col("status").isin(*statuses)).collect()
    return [r.asDict() for r in rows]


def done_recently(ops, days: int) -> list[tuple[int, int]]:
    with ops.cursor() as cur:
        cur.execute("SELECT request_id, subject_mmsi FROM erasure_requests WHERE status = 'DONE' "
                    "AND completed_at > now() - make_interval(days => %s)", (days,))
        return cur.fetchall()


def erase_one(spark, ops, srv, req: dict, cfg: dict, apply: bool) -> dict:
    rid, token = req["request_id"], req["subject_token"]
    with ops.cursor() as cur:
        cur.execute("SELECT subject_mmsi, status FROM erasure_requests WHERE request_id = %s", (rid,))
        row = cur.fetchone()
    if row is None:
        return {"request_id": rid, "status": "UNKNOWN_IN_SOURCE"}
    mmsi, src_status = row
    if src_status == "DONE":       # source = system of record; Silver may lag (CDC) → never redo nor overwrite audit
        return {"request_id": rid, "subject_token": token, "action": "already done (source)"}
    resumed = src_status == "IN_PROGRESS"   # a previous run was interrupted: some tables may be deleted, not vacuumed
    tgs = targets(spark, token, mmsi)
    before = {tg["table"]: snapshot(spark, tg) for tg in tgs}
    with srv.conn.cursor() as cur:
        cur.execute("SELECT (SELECT count(*) FROM rt.vessel_last_position WHERE vessel_token = %s),"
                    " (SELECT count(*) FROM rt.anomaly_feed WHERE vessel_token = %s),"
                    " (SELECT count(*) FROM vault.vessel_identity WHERE vessel_token = %s)", (token,) * 3)
        srv_before = dict(zip(("rt.vessel_last_position", "rt.anomaly_feed", "vault.vessel_identity"),
                              cur.fetchone(), strict=True))
    with ops.cursor() as cur:
        cur.execute("SELECT (SELECT count(*) FROM port_calls WHERE mmsi = %s),"
                    " (SELECT count(*) FROM vessel_registry WHERE mmsi = %s)", (mmsi, mmsi))
        src_before = dict(zip(("portops.port_calls", "portops.vessel_registry"), cur.fetchone(), strict=True))
    report = {"request_id": rid, "subject_token": token, "source_status": src_status,
              "lakehouse_before": {k: v["rows"] for k, v in before.items() if v["rows"]},
              "serving_before": srv_before, "source_before": src_before}
    if not apply:
        report["action"] = "would erase"
        return report

    # audit BEFORE any deletion; first values win (ON CONFLICT DO NOTHING) → a resumed run never overwrites them
    started = datetime.now(timezone.utc).replace(tzinfo=None)
    with srv.conn.cursor() as cur:
        for k, n in [*((k, v["rows"]) for k, v in before.items()), *srv_before.items(), *src_before.items()]:
            cur.execute("INSERT INTO ops.erasure_audit (request_id, table_name, rows_before, executed_at) "
                        "VALUES (%s, %s, %s, %s) ON CONFLICT (request_id, table_name) DO NOTHING",
                        (rid, k, n, started))
        # opposition list FIRST (Art. 21): from the next micro-batch on, ingestion drops the subject, so nothing new
        # lands between the deletes below and the end of the job
        cur.execute("INSERT INTO vault.subject_optout (subject_token, request_id) VALUES (%s, %s) "
                    "ON CONFLICT (subject_token) DO NOTHING", (token, rid))
    with ops.cursor() as cur:                       # 1 + 3: source system (CDC carries the deletes downstream)
        cur.execute("UPDATE erasure_requests SET status = 'IN_PROGRESS' WHERE request_id = %s", (rid,))
        cur.execute("DELETE FROM port_calls WHERE mmsi = %s", (mmsi,))
        cur.execute("DELETE FROM vessel_registry WHERE mmsi = %s", (mmsi,))
    hours = cfg["vacuum_retain_hours"]
    touched = []
    for tg in tgs:                                   # 4: lakehouse
        if before[tg["table"]]["rows"]:
            spark.sql(f"DELETE FROM delta.`{tg['path']}` WHERE {tg['where']}")
            touched.append(tg)
    with srv.conn.cursor() as cur:                   # 5: serving + vault (vault last: it maps token → identity)
        cur.execute("DELETE FROM rt.vessel_last_position WHERE vessel_token = %s", (token,))
        cur.execute("DELETE FROM rt.anomaly_feed WHERE vessel_token = %s", (token,))
        cur.execute("DELETE FROM vault.vessel_identity WHERE vessel_token = %s", (token,))
    # 6: physical removal — on a resumed request ALL target tables (deleted before the interruption, maybe not vacuumed)
    purge = tgs if resumed else touched
    for tg in purge:
        spark.sql(f"REORG TABLE delta.`{tg['path']}` APPLY (PURGE)")
        spark.sql(f"VACUUM delta.`{tg['path']}` RETAIN {hours} HOURS")
    after, gone, history = {}, {}, {}
    for tg in tgs:                                   # 7: evidence
        after[tg["table"]] = spark.read.format("delta").load(tg["path"]).filter(F.expr(tg["where"])).count()
    for tg in purge:
        old = before[tg["table"]]["files"]
        gone[tg["table"]] = f"{sum(not os.path.exists(local_path(f)) for f in old)}/{len(old)}"
        h = (spark.sql(f"DESCRIBE HISTORY delta.`{tg['path']}`").filter("operation = 'DELETE'")
             .orderBy(F.col("version").desc()).first())
        history[tg["table"]] = {"version": h["version"], "operation": h["operation"],
                                "deleted_rows": (h["operationMetrics"] or {}).get("numDeletedRows")} if h else None
    now = datetime.now(timezone.utc)
    with ops.cursor() as cur:                        # 8: request done (→ CDC → silver.erasure_requests)
        cur.execute("UPDATE erasure_requests SET status = 'DONE', completed_at = %s, "
                    "note = coalesce(note, '') || ' | erased by straitwatch_governance_daily' WHERE request_id = %s",
                    (now, rid))
    with srv.conn.cursor() as cur:                   # audit AFTER: only the outcome columns are updated
        for k in [*before, *srv_before, *src_before]:
            cur.execute("UPDATE ops.erasure_audit SET rows_after = %s, files_removed = %s, executed_at = %s "
                        "WHERE request_id = %s AND table_name = %s",
                        (after.get(k, 0), gone.get(k), now.replace(tzinfo=None), rid, k))
    report.update(action="erased (resumed)" if resumed else "erased", completed_at=now.isoformat(),
                  lakehouse_after_nonzero={k: v for k, v in after.items() if v}, files_removed=gone,
                  delete_history=history)
    return report


def sweep(spark, ops, cfg: dict, apply: bool) -> dict:
    """Recently erased subjects (DONE in the last `sweep_days`): every target table is re-checked and re-purged.
    Catches the late CDC before-images of the source deletes and anything written in the short window before the
    opposition list took effect (a micro-batch already in flight)."""
    from straitwatch.common.hashing import token_py

    pepper = read_secret("pepper")
    out = {}
    for rid, mmsi in done_recently(ops, cfg["sweep_days"]):
        for tg in targets(spark, token_py(pepper, mmsi), mmsi):
            n = spark.read.format("delta").load(tg["path"]).filter(F.expr(tg["where"])).count()
            if n and apply:
                spark.sql(f"DELETE FROM delta.`{tg['path']}` WHERE {tg['where']}")
                spark.sql(f"REORG TABLE delta.`{tg['path']}` APPLY (PURGE)")
                spark.sql(f"VACUUM delta.`{tg['path']}` RETAIN {cfg['vacuum_retain_hours']} HOURS")
            if n:
                out[f"{rid}:{tg['table']}"] = n
    return out


def verify(spark, ops) -> dict:
    """Every DONE subject: 0 rows in every token table, Bronze CDC, serving and vault."""
    from straitwatch.common.hashing import token_py

    pepper = read_secret("pepper")
    srv = serving()
    res = {}
    with ops.cursor() as cur:
        cur.execute("SELECT request_id, subject_mmsi, completed_at FROM erasure_requests WHERE status = 'DONE'")
        done = cur.fetchall()
    for rid, mmsi, completed in done:
        token = token_py(pepper, mmsi)
        left = {}
        for tg in targets(spark, token, mmsi):
            n = spark.read.format("delta").load(tg["path"]).filter(F.expr(tg["where"])).count()
            if n:
                left[tg["table"]] = n
        with srv.conn.cursor() as cur:
            cur.execute("SELECT (SELECT count(*) FROM rt.vessel_last_position WHERE vessel_token = %s)"
                        " + (SELECT count(*) FROM rt.anomaly_feed WHERE vessel_token = %s)"
                        " + (SELECT count(*) FROM vault.vessel_identity WHERE vessel_token = %s)", (token,) * 3)
            if (n := cur.fetchone()[0]):
                left["serving+vault"] = n
        with ops.cursor() as cur:
            cur.execute("SELECT (SELECT count(*) FROM port_calls WHERE mmsi = %s)"
                        " + (SELECT count(*) FROM vessel_registry WHERE mmsi = %s)", (mmsi, mmsi))
            if (n := cur.fetchone()[0]):
                left["portops"] = n
        with srv.conn.cursor() as cur:   # the subject must stay on the opposition list
            cur.execute("SELECT count(*) FROM vault.subject_optout WHERE subject_token = %s", (token,))
            if not cur.fetchone()[0]:
                left["optout_missing"] = 1
        res[rid] = {"completed_at": completed.isoformat() if completed else None, "remaining": left}
    return res


def main() -> int:
    ap = argparse.ArgumentParser()
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--dry-run", action="store_true")
    g.add_argument("--apply", action="store_true")
    g.add_argument("--verify", action="store_true")
    a = ap.parse_args()
    cfg = yaml.safe_load((project_root() / "config" / "retention.yaml").read_text(encoding="utf-8"))["erasure"]
    spark = get_spark("erasure")
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "false")
    ops = pg_ops()
    if a.verify:
        res = verify(spark, ops)
        ok = all(not v["remaining"] for v in res.values())
        print("ERASURE_VERIFY", json.dumps({"ok": ok, "requests": res}, default=str))
        spark.stop()
        return 0 if ok else 1
    srv = serving()
    reports = [erase_one(spark, ops, srv, r, cfg, a.apply) for r in pending(spark)]
    swept = sweep(spark, ops, cfg, a.apply)
    print("ERASURE", json.dumps({"dry_run": a.dry_run, "requests": reports, "sweep": swept}, default=str))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
