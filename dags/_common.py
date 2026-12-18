"""Shared DAG settings (T7.x). Spark tasks run the project jobs with SparkSubmitOperator on `spark_default`
(dev: local[2] inside the Airflow container; test machine: spark://spark-master:7077)."""
from __future__ import annotations

import os
from datetime import timedelta

APP = "/opt/app/src/straitwatch"
SPARK = dict(conn_id="spark_default", verbose=False,
             conf={"spark.driver.memory": os.environ.get("AIRFLOW_SPARK_DRIVER_MEM", "1g"),
                   "spark.cores.max": "2", "spark.executor.cores": "1", "spark.executor.memory": "1g",
                   "spark.sql.shuffle.partitions": "8"})
# Processed hour. Airflow 3 gives MANUAL runs an empty data interval (start = end = trigger time) → fall back to the
# hour of the logical date. Naive UTC strings: the jobs compare them with Delta timestamps (UTC session time zone).
_START = ("(data_interval_start if data_interval_end > data_interval_start "
          "else logical_date.replace(minute=0, second=0, microsecond=0))")
WINDOW = ["--from", "{{ " + _START + ".strftime('%Y-%m-%dT%H:%M:%S') }}",
          "--to", "{{ (" + _START + " + macros.timedelta(hours=1)).strftime('%Y-%m-%dT%H:%M:%S') }}"]


def window_bounds(data_interval_start, data_interval_end, logical_date):
    """Same rule as WINDOW, for Python tasks (naive UTC datetimes)."""
    from datetime import timedelta as _td

    if data_interval_end > data_interval_start:
        start = data_interval_start
    else:
        start = logical_date.replace(minute=0, second=0, microsecond=0)
    return start.replace(tzinfo=None), (start + _td(hours=1)).replace(tzinfo=None)


def alert_on_failure(context) -> None:
    """Failure callback → ops.alerts (Grafana alert rule in WP8)."""
    try:
        from straitwatch.common.pg import ServingDB

        ti = context["task_instance"]
        ServingDB().alert("airflow", "critical", f"{ti.dag_id}.{ti.task_id} failed",
                          f"run_id={context.get('run_id')} try={ti.try_number}")
    except Exception as e:  # noqa: BLE001 — never mask the original failure
        print(f"alert callback failed: {e}")


DEFAULT_ARGS = {"owner": "role-C", "retries": 1, "retry_delay": timedelta(minutes=2),
                "on_failure_callback": alert_on_failure}
