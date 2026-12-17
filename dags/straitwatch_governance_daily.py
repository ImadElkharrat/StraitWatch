"""T7.4 / T9.3 — governance DAG (dry-run by default: lists what WOULD be deleted; trigger with {"dry_run": false}).

retention → process_erasure_requests (GDPR erasure through CDC, batch/erasure.py) → verify_erasure (every DONE
subject has 0 rows left in the lakehouse, serving DB, vault and source) → catalog_sync (T9.1: table properties,
owners, PII tags from the registry)."""
from __future__ import annotations

from datetime import datetime

from _common import APP, DEFAULT_ARGS, SPARK
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Param

with DAG(dag_id="straitwatch_governance_daily", schedule="@daily", start_date=datetime(2026, 11, 18),
         catchup=False, max_active_runs=1, default_args=DEFAULT_ARGS, tags=["straitwatch", "governance", "gdpr"],
         doc_md=__doc__, params={"dry_run": Param(True, type="boolean")}) as dag:
    retention = SparkSubmitOperator(
        task_id="retention", application=f"{APP}/batch/retention.py",
        application_args=["{{ '--dry-run' if params.dry_run else '--apply' }}"], **SPARK)
    erasure = SparkSubmitOperator(
        task_id="process_erasure_requests", application=f"{APP}/batch/erasure.py",
        application_args=["{{ '--dry-run' if params.dry_run else '--apply' }}"],
        doc_md="T9.3 — erasure through CDC (plan B11): source, lakehouse, serving, vault, REORG/VACUUM, DONE",
        **SPARK)
    verify = SparkSubmitOperator(
        task_id="verify_erasure", application=f"{APP}/batch/erasure.py", application_args=["--verify"],
        doc_md="T9.3 — fails if any DONE subject still has rows somewhere", **SPARK)
    catalog = SparkSubmitOperator(
        task_id="catalog_sync", application=f"{APP}/governance/catalog_sync.py",
        application_args=["{{ '--dry-run' if params.dry_run else '--apply' }}"],
        doc_md="T9.1 — registry → Delta table properties (owner, description, PII level and column tags)", **SPARK)
    retention >> erasure >> verify >> catalog
