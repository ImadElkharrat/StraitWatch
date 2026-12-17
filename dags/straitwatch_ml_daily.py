"""T7.3 — ML DAG: build training set → train (MLflow run, register, alias challenger; promotion rule inside
train_eta: champion only if MAE <= 0.95 × champion) → smoke-score the champion in a fresh process."""
from __future__ import annotations

from datetime import datetime

from _common import APP, DEFAULT_ARGS, SPARK
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import DAG, Param

REGION = ["--region", "{{ params.region }}"]

with DAG(dag_id="straitwatch_ml_daily", schedule="@daily", start_date=datetime(2026, 11, 18), catchup=False,
         max_active_runs=1, default_args=DEFAULT_ARGS, tags=["straitwatch", "ml"], doc_md=__doc__,
         params={"region": Param("denmark", enum=["denmark", "gibraltar"])}) as dag:
    build = SparkSubmitOperator(task_id="build_training_set", application=f"{APP}/ml/build_training_set.py",
                                application_args=REGION, **SPARK)
    train = SparkSubmitOperator(task_id="train_register_promote", application=f"{APP}/ml/train_eta.py",
                                application_args=REGION, **SPARK)
    smoke = SparkSubmitOperator(task_id="smoke_score_champion", application=f"{APP}/ml/score_smoke.py",
                                application_args=REGION, **SPARK)
    build >> train >> smoke
