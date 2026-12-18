"""T7.2 — master DAG (plan B7): checks → silver_batch → quality → gold_batch → reconcile → serve → governance.
Hourly, max_active_runs=1, catchup=False. A blocking data-quality failure in the window short-circuits everything
downstream and raises an alert (ops.alerts)."""
from __future__ import annotations

import os
import socket
from datetime import datetime

from _common import APP, DEFAULT_ARGS, SPARK, WINDOW, window_bounds
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Param, TaskGroup, task


def _streaming_required() -> bool:
    return os.environ.get("STRAITWATCH_REQUIRE_STREAMING", "true") == "true"


with DAG(dag_id="straitwatch_pipeline", schedule="@hourly", start_date=datetime(2026, 11, 18), catchup=False,
         max_active_runs=1, default_args=DEFAULT_ARGS, tags=["straitwatch", "lambda"], doc_md=__doc__,
         params={"lateness_min": Param(120, type="integer")}) as dag:

    with TaskGroup("checks") as checks:
        @task
        def streaming_heartbeat_ok():
            """T7.5 — the streaming app writes ops.pipeline_heartbeat at every micro-batch."""
            from straitwatch.common.config import load_config
            from straitwatch.common.pg import ServingDB

            max_age = load_config("thresholds")["orchestration"]["heartbeat_max_age_min"]
            db = ServingDB()
            with db.conn.cursor() as cur:
                cur.execute("SELECT query, extract(epoch FROM (now() AT TIME ZONE 'utc') - updated_at) / 60 "
                            "FROM ops.pipeline_heartbeat")
                ages = {q: float(a) for q, a in cur.fetchall()}
            stale = {q: round(a, 1) for q, a in ages.items() if a > max_age}
            if not ages or stale:
                msg = f"streaming heartbeat stale (> {max_age} min): {stale or 'no heartbeat yet'}"
                db.alert("airflow.checks", "warning", msg)
                if _streaming_required():
                    raise RuntimeError(msg)
                print("WARNING (dev machine, streaming not required):", msg)
            return ages

        @task
        def kafka_reachable():
            host, port = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092").split(":")
            try:
                socket.create_connection((host, int(port)), timeout=5).close()
                return True
            except OSError as e:
                if _streaming_required():
                    raise
                print("WARNING (dev machine): Kafka not reachable:", e)
                return False

        streaming_heartbeat_ok()
        kafka_reachable()

    with TaskGroup("silver_batch") as silver_batch:
        SparkSubmitOperator(task_id="compact_silver", application=f"{APP}/batch/maintenance.py",
                            # Gibraltar pipeline tables only (the DMA archive is maintained by its own backfill)
                            application_args=["--layer", "silver", "--vacuum-hours", "168", "--tables",
                                              "ais_position,ais_static,ais_quarantine,port_calls,vessel_registry,"
                                              "erasure_requests"], **SPARK)

    with TaskGroup("quality") as quality:
        gx = SparkSubmitOperator(task_id="gx_validate_silver_window",
                                 application=f"{APP}/quality/run_validation.py", application_args=WINDOW, **SPARK)

        @task.short_circuit
        def dq_gate(data_interval_start=None, data_interval_end=None, logical_date=None):
            """Blocks downstream when the streaming quality gate failed badly inside the window."""
            from straitwatch.common.config import load_config
            from straitwatch.common.pg import ServingDB

            q = load_config("thresholds")["quality"]
            t0, t1 = window_bounds(data_interval_start, data_interval_end, logical_date)
            db = ServingDB()
            with db.conn.cursor() as cur:
                cur.execute("SELECT coalesce(min(success_pct), 100), coalesce(sum(failed_rows), 0), "
                            "coalesce(sum(checked_rows), 0), count(*) FROM ops.dq_results "
                            "WHERE run_kind = 'stream' AND run_ts >= %s AND run_ts < %s", (t0, t1))
                min_pct, failed, checked, n = cur.fetchone()
            share = float(failed) / float(checked) if checked else 0.0
            ok = float(min_pct) >= q["min_stream_success_pct"] and share <= q["max_quarantine_share"]
            print(f"dq_gate: {n} stream batches, min success {float(min_pct):.2f} %, "
                  f"quarantined share {share:.4f} -> {'PASS' if ok else 'BLOCK'}")
            if not ok:
                db.alert("airflow.dq_gate", "critical", f"blocking data-quality failure in {t0} - {t1}",
                         f"min_success_pct={min_pct} quarantined_share={share:.4f}")
            return ok

        gx >> dq_gate()

    with TaskGroup("gold_batch") as gold_batch:
        SparkSubmitOperator(task_id="build_hourly", application=f"{APP}/batch/gold_batch.py",
                            application_args=WINDOW, **SPARK)

    with TaskGroup("reconcile") as reconcile:
        rec = SparkSubmitOperator(task_id="reconcile_speed_vs_batch", application=f"{APP}/batch/reconcile.py",
                                  application_args=["--lateness-min", "{{ params.lateness_min }}"], **SPARK)
        cube = SparkSubmitOperator(task_id="build_cube", application=f"{APP}/batch/cube.py", **SPARK)
        rec >> cube

    with TaskGroup("serve") as serve:
        EmptyOperator(task_id="refresh_thrift_catalog", doc_md="WP8 — register Gold tables in the Thrift Server")

    with TaskGroup("governance") as governance:
        EmptyOperator(task_id="trigger_catalog_ingestion", doc_md="WP9 — OpenMetadata ingestion / lineage push")

    checks >> silver_batch >> quality >> gold_batch >> reconcile >> serve >> governance
