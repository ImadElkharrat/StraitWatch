"""T5.3 — build gold.cube_traffic from sql/gold/cube.sql (full recompute, overwrite → idempotent).
Verify: cube totals at the hour grain equal gold.traffic_hourly_batch on the same (finalised) hours."""
from __future__ import annotations

import json
import sys

from pyspark.sql import Window
from pyspark.sql import functions as F

from straitwatch.common.config import project_root
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import GOLD, SILVER, create_all


def build(spark):
    pos = spark.read.format("delta").load(SILVER["ais_position"].path)
    pos.createOrReplaceTempView("pos")
    spark.read.format("delta").load(GOLD["transits"].path).createOrReplaceTempView("tr")
    spark.read.format("delta").load(GOLD["anomaly_events"].path).createOrReplaceTempView("an")
    w = Window.partitionBy("vessel_token").orderBy(F.col("event_ts").desc())
    (pos.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
     .select("vessel_token", "zone_id", "ship_type_group", "flag_mid").createOrReplaceTempView("vattr"))
    sql = (project_root() / "sql" / "gold" / "cube.sql").read_text(encoding="utf-8")
    cube = (spark.sql(sql).withColumn("gid", F.col("gid").cast("int"))  # grouping_id() returns BIGINT
            .withColumn("computed_at", F.current_timestamp()))
    cube.write.format("delta").mode("overwrite").save(GOLD["cube_traffic"].path)
    return spark.read.format("delta").load(GOLD["cube_traffic"].path)


def main() -> int:
    spark = get_spark("gold-cube")
    create_all(spark, GOLD)
    cube = build(spark)
    total = cube.filter("gid = 31").first()
    # the cube covers all Silver, the hourly batch table only FINALISED hours → compare on the same hours:
    # cube rows at the (day, hour, zone, type) grain (gid = 1: only flag_mid aggregated) restricted to batch hours
    hb = spark.read.format("delta").load(GOLD["traffic_hourly_batch"].path)
    hours = hb.select(F.to_date("hour_ts").alias("day"), F.hour("hour_ts").alias("hour_of_day")).distinct()
    same = cube.filter("gid = 1").join(hours, ["day", "hour_of_day"]).agg(
        F.sum("msgs").alias("msgs"), F.sum("transits").alias("transits")).first()
    hourly = hb.agg(F.sum("msgs").alias("msgs"),
                    (F.sum("transits_eb") + F.sum("transits_wb")).alias("transits")).first()
    res = {"rows": cube.count(), "grouping_sets": cube.select("gid").distinct().count(),
           "grand_total_all_silver": {"msgs": total.msgs, "vessels": total.vessels, "transits": total.transits,
                                      "anomalies": total.anomalies},
           "cube_on_batch_hours": {"msgs": same.msgs, "transits": same.transits},
           "hourly_batch": {"msgs": hourly.msgs, "transits": hourly.transits, "hours": hours.count()}}
    res["check_msgs"] = same.msgs == hourly.msgs
    res["check_transits"] = (same.transits or 0) == (hourly.transits or 0)
    print("CUBE", json.dumps(res, default=str))
    spark.stop()
    return 0 if res["check_msgs"] and res["check_transits"] else 1


if __name__ == "__main__":
    sys.exit(main())
