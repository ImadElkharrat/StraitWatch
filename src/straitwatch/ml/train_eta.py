"""T6.3 / T6.4 — train the ETA-to-gate model (GBT, compared with a RandomForest), evaluate it against the physics
baseline (distance ÷ closing speed), track everything in MLflow, register it and promote it (plan B9).

spark-submit .../ml/train_eta.py --region denmark
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from datetime import datetime

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from straitwatch.common.config import load_config
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import GOLD_ML, create_all
from straitwatch.transforms.features import CAT_FEATURES, NUM_FEATURES, STATIC_FEATURES

LABEL = "minutes_to_gate"
BANDS = [(0, 5), (5, 10), (10, 20), (20, 40)]


def pipeline(regressor) -> Pipeline:
    num = NUM_FEATURES + STATIC_FEATURES
    imp = Imputer(inputCols=num, outputCols=[f"{c}_i" for c in num], strategy="median")
    idx = [StringIndexer(inputCol=c, outputCol=f"{c}_ix", handleInvalid="keep") for c in CAT_FEATURES]
    ohe = OneHotEncoder(inputCols=[f"{c}_ix" for c in CAT_FEATURES], outputCols=[f"{c}_oh" for c in CAT_FEATURES],
                        handleInvalid="keep")
    asm = VectorAssembler(inputCols=[f"{c}_i" for c in NUM_FEATURES + STATIC_FEATURES] +
                          [f"{c}_oh" for c in CAT_FEATURES], outputCol="features", handleInvalid="keep")
    return Pipeline(stages=[imp, *idx, ohe, asm, regressor])


def gbt(max_depth, max_iter, step_size):
    return GBTRegressor(featuresCol="features", labelCol=LABEL, maxDepth=max_depth, maxIter=max_iter,
                        stepSize=step_size, seed=42)


def metrics(pred: DataFrame, col: str) -> dict:
    """MAE, RMSE, median AE, % within ±5 min of `col` vs the label (rows where `col` is not null)."""
    e = pred.filter(F.col(col).isNotNull()).withColumn("ae", F.abs(F.col(col) - F.col(LABEL)))
    r = e.agg(F.avg("ae").alias("mae"), F.sqrt(F.avg(F.col("ae") ** 2)).alias("rmse"),
              F.percentile_approx("ae", 0.5).alias("median_ae"),
              (F.avg((F.col("ae") <= 5).cast("double")) * 100).alias("pct_within_5min"),
              F.count("*").alias("n")).first()
    return {k: (float(v) if v is not None else None) for k, v in r.asDict().items()}


def sliced(pred: DataFrame, col: str) -> list[tuple[str, str, float]]:
    out = []
    for lo, hi in BANDS:
        m = metrics(pred.filter((F.col("dist_to_gate_nm") >= lo) & (F.col("dist_to_gate_nm") < hi)), col)
        if m["n"]:
            out += [(f"dist_{lo}_{hi}nm", k, v) for k, v in m.items() if v is not None]
    for t in [r.ship_type_group for r in pred.select("ship_type_group").distinct().collect()]:
        m = metrics(pred.filter(F.col("ship_type_group") == t), col)
        if m["n"] >= 20:
            out += [(f"type_{t}", k, v) for k, v in m.items() if v is not None]
    return out


def importance_artifacts(model, tmp: str) -> list[str]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    names = [f"{c}" for c in NUM_FEATURES + STATIC_FEATURES] + [f"{c} (one-hot)" for c in CAT_FEATURES]
    imp = model.stages[-1].featureImportances.toArray()
    pairs = sorted(zip(names, imp[:len(names)], strict=False), key=lambda x: -x[1])
    csv = os.path.join(tmp, "feature_importance.csv")
    with open(csv, "w", encoding="utf-8") as f:
        f.write("feature,importance\n" + "".join(f"{n},{v:.5f}\n" for n, v in pairs))
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.barh([n for n, _ in pairs][::-1], [v for _, v in pairs][::-1])
    ax.set_title("GBT feature importance")
    png = os.path.join(tmp, "feature_importance.png")
    fig.savefig(png, dpi=110, bbox_inches="tight")
    plt.close(fig)
    return [csv, png]


def error_histogram(pred: DataFrame, tmp: str) -> str:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    p = pred.select((F.col("prediction") - F.col(LABEL)).alias("m"),
                    (F.col("naive_eta_min") - F.col(LABEL)).alias("b")).toPandas()
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.hist(p["b"].dropna().clip(-60, 60), bins=60, alpha=0.5, label="baseline (distance / speed)")
    ax.hist(p["m"].clip(-60, 60), bins=60, alpha=0.6, label="GBT model")
    ax.set_xlabel("prediction − actual (min)")
    ax.legend()
    png = os.path.join(tmp, "error_histogram.png")
    fig.savefig(png, dpi=110, bbox_inches="tight")
    plt.close(fig)
    return png


def main() -> int:
    import mlflow
    import mlflow.spark
    from mlflow.tracking import MlflowClient

    ap = argparse.ArgumentParser()
    ap.add_argument("--region", default="denmark")
    a = ap.parse_args()
    cfg = load_config("ml")
    mcfg = cfg["mlflow"]
    os.makedirs(mcfg["artifact_root"], exist_ok=True)
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", mcfg["tracking_uri"]))  # server (WP7) or sqlite
    client = MlflowClient()
    if client.get_experiment_by_name(mcfg["experiment"]) is None:
        # sqlite fallback: local artifact root; tracking server: its own proxied store (mlflow-artifacts:/)
        local = mlflow.get_tracking_uri().startswith("sqlite")
        client.create_experiment(mcfg["experiment"], artifact_location=mcfg["artifact_root"] if local else None)
    mlflow.set_experiment(mcfg["experiment"])

    spark = get_spark(f"train-eta-{a.region}")
    create_all(spark, GOLD_ML)
    path = GOLD_ML["eta_training_set"].path
    ds = spark.read.format("delta").load(path).filter(F.col("region") == a.region).cache()
    # version of the last DATA write (property updates by create_all also create versions — ignore them)
    ds_version = (spark.sql(f"DESCRIBE HISTORY delta.`{path}`")
                  .filter(~F.col("operation").isin("SET TBLPROPERTIES", "CREATE TABLE"))
                  .agg(F.max("version")).first()[0])
    train, valid, test = (ds.filter(F.col("split") == s) for s in ("train", "valid", "test"))
    n = {s: d.count() for s, d in (("train", train), ("valid", valid), ("test", test))}
    mae_ev = RegressionEvaluator(labelCol=LABEL, predictionCol="prediction", metricName="mae")

    with mlflow.start_run(run_name=f"gbt-grid-{a.region}") as parent:
        mlflow.set_tags({"region": a.region, "git_sha": os.environ.get("GIT_SHA", "uncommitted"),
                         "training_set": f"{path}@v{ds_version}"})
        mlflow.log_params({"rows_train": n["train"], "rows_valid": n["valid"], "rows_test": n["test"],
                           "training_set_delta_version": ds_version, "features": ",".join(NUM_FEATURES +
                                                                                           STATIC_FEATURES +
                                                                                           CAT_FEATURES)})
        best = None
        for p in cfg["grid"]:
            with mlflow.start_run(run_name=f"gbt-d{p['max_depth']}-i{p['max_iter']}", nested=True):
                model = pipeline(gbt(**p)).fit(train)
                vmae = mae_ev.evaluate(model.transform(valid))
                mlflow.log_params(p)
                mlflow.log_metric("valid_mae", vmae)
                if best is None or vmae < best[0]:
                    best = (vmae, p, model)
        with mlflow.start_run(run_name="random-forest", nested=True):  # comparison model (plan T6.3)
            rf = pipeline(RandomForestRegressor(featuresCol="features", labelCol=LABEL, numTrees=60, maxDepth=8,
                                                seed=42)).fit(train)
            rf_test = metrics(rf.transform(test), "prediction")
            mlflow.log_metrics({f"test_{k}": v for k, v in rf_test.items() if v is not None})
        vmae, p, model = best
        pred = model.transform(test).cache()
        m, b = metrics(pred, "prediction"), metrics(pred, "naive_eta_min")
        mlflow.log_params({f"best_{k}": v for k, v in p.items()})
        mlflow.log_metrics({"best_valid_mae": vmae, **{f"test_{k}": v for k, v in m.items() if v is not None},
                            **{f"baseline_test_{k}": v for k, v in b.items() if v is not None},
                            "rf_test_mae": rf_test["mae"]})
        with tempfile.TemporaryDirectory() as tmp:
            for f in importance_artifacts(model, tmp) + [error_histogram(pred, tmp)]:
                mlflow.log_artifact(f)
        info = mlflow.spark.log_model(model, artifact_path="model", registered_model_name=mcfg["model_name"])
        version = str(client.get_latest_versions(mcfg["model_name"])[0].version) if not getattr(
            info, "registered_model_version", None) else str(info.registered_model_version)
        client.set_registered_model_alias(mcfg["model_name"], "challenger", version)

        # promotion: champion only if MAE <= ratio × current champion MAE (or no champion yet)
        promoted, champ_mae = False, None
        try:
            champ = client.get_model_version_by_alias(mcfg["model_name"], "champion")
            champ_mae = client.get_run(champ.run_id).data.metrics.get("test_mae")
        except Exception:  # noqa: BLE001 — no champion yet
            champ = None
        if champ is None or (champ_mae and m["mae"] <= mcfg["promote_if_mae_ratio_below"] * champ_mae):
            client.set_registered_model_alias(mcfg["model_name"], "champion", version)
            promoted = True
        mlflow.set_tags({"promoted_to_champion": str(promoted)})

        rows = [(parent.info.run_id, version, model_name, a.region, "test", k, "all", v)
                for model_name, mm in (("gbt", m), ("baseline", b), ("random_forest", rf_test))
                for k, v in mm.items() if v is not None]
        rows += [(parent.info.run_id, version, "gbt", a.region, "test", k, s, v)
                 for s, k, v in sliced(pred, "prediction")]
        rows += [(parent.info.run_id, version, "baseline", a.region, "test", k, s, v)
                 for s, k, v in sliced(pred, "naive_eta_min")]
        ev = spark.createDataFrame(rows, "run_id string, model_version string, model string, region string, "
                                         "split string, metric string, slice string, value double") \
            .withColumn("eval_ts", F.lit(datetime.utcnow()))
        ev.write.format("delta").mode("append").save(GOLD_ML["ml_eval"].path)

    res = {"region": a.region, "rows": n, "best_params": p, "test": m, "baseline_test": b,
           "random_forest_test": rf_test, "model_version": version, "promoted_to_champion": promoted,
           "previous_champion_mae": champ_mae, "beats_baseline": m["mae"] < b["mae"],
           "mae_vs_baseline": round(m["mae"] / b["mae"], 3) if b["mae"] else None, "run_id": parent.info.run_id}
    print("TRAIN_ETA", json.dumps(res, default=str))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
