"""T6.4 Verify — load models:/straitwatch_eta@champion in a FRESH process and score the test split
(batch smoke scoring → gold.eta_predictions). Streaming scoring with alias hot-reload is P1 (T6.5)."""
from __future__ import annotations

import argparse
import json
import os
import sys

from pyspark.sql import functions as F

from straitwatch.common.config import load_config
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import GOLD_ML, create_all


def main() -> int:
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient

    ap = argparse.ArgumentParser()
    ap.add_argument("--region", default="denmark")
    a = ap.parse_args()
    m = load_config("ml")["mlflow"]
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", m["tracking_uri"]))  # server (WP7) or sqlite
    uri = f"models:/{m['model_name']}@champion"
    version = MlflowClient().get_model_version_by_alias(m["model_name"], "champion").version
    spark = get_spark("eta-score-smoke")
    create_all(spark, GOLD_ML)
    model = mlflow.spark.load_model(uri)
    test = (spark.read.format("delta").load(GOLD_ML["eta_training_set"].path)
            .filter((F.col("region") == a.region) & (F.col("split") == "test")))
    pred = (model.transform(test)
            .select("vessel_token", "event_ts", F.col("prediction").alias("eta_pred_min"), "naive_eta_min",
                    F.lit(str(version)).alias("model_version"), F.current_timestamp().alias("scored_at"),
                    F.lit(a.region).alias("region"), "minutes_to_gate"))
    pred.drop("minutes_to_gate").write.format("delta").mode("append").save(GOLD_ML["eta_predictions"].path)
    r = pred.agg(F.count("*").alias("n"), F.avg(F.abs(F.col("eta_pred_min") - F.col("minutes_to_gate"))).alias("mae"))\
        .first()
    print("SCORE_SMOKE", json.dumps({"model_uri": uri, "version": version, "scored": r.n, "mae": r.mae}))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
