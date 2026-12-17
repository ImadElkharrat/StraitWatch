"""Spark session factory (plan B1). Jars are baked into the image — no --packages at runtime.
Cluster settings come from spark-defaults.conf; `local=True` gives a small session for unit tests."""
from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str, local: bool = False) -> SparkSession:
    b = (SparkSession.builder.appName(app_name)
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC"))
    if local:
        b = (b.master("local[2]")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false")
             .config("spark.driver.memory", "512m"))
    return b.getOrCreate()
