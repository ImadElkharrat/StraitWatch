"""Reprocess zone_id in Silver after a change of config/aoi.yaml zones (plan §5.5: logic change → reprocess).
Uses the same zone function as the streaming path; MERGE only where the zone changes. Idempotent."""
from __future__ import annotations

import json
import sys

from pyspark.sql import functions as F

from straitwatch.common.config import load_config
from straitwatch.common.geo import zone_id_col
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import SILVER


def main() -> int:
    from delta.tables import DeltaTable

    spark = get_spark("silver-rezone")
    zones = load_config("aoi")["zones"]
    out = {}
    for key in ("ais_position", "ais_position_dk"):
        t = DeltaTable.forPath(spark, SILVER[key].path)
        new = t.toDF().select("msg_id", "event_date", zone_id_col(zones).alias("new_zone"), "zone_id") \
            .filter(~F.col("new_zone").eqNullSafe(F.col("zone_id")))
        n = new.count()
        if n:
            (t.alias("t").merge(new.alias("s"), "t.event_date = s.event_date AND t.msg_id = s.msg_id")
             .whenMatchedUpdate(set={"zone_id": "s.new_zone"}).execute())
        out[SILVER[key].name] = n
    after = spark.read.format("delta").load(SILVER["ais_position"].path).groupBy("zone_id").count().collect()
    out["zones_after"] = {r.zone_id: r["count"] for r in after}
    print("REZONE", json.dumps(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
