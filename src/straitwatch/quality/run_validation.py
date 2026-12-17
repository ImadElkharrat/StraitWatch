"""T7.2 quality group — GX validation of the Silver window [--from, --to) with the Spark engine (blocking suite),
result written to gold.dq_results / ops.dq_results. Exit 1 if Silver itself breaks the blocking contract."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime

from pyspark.sql import functions as F

from straitwatch.common.pg import ServingDB
from straitwatch.common.spark import get_spark
from straitwatch.common.tables import GOLD_DQ, SILVER, create_all
from straitwatch.quality.runner import SparkGate
from straitwatch.quality.suites import BLOCKING_SILVER, SILVER_WINDOW_COLUMNS


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="from_", required=True)
    ap.add_argument("--to", required=True)
    a = ap.parse_args()
    t0, t1 = datetime.fromisoformat(a.from_[:19]), datetime.fromisoformat(a.to[:19])
    spark = get_spark("gx-validate-silver")
    create_all(spark, GOLD_DQ)
    win = (spark.read.format("delta").load(SILVER["ais_position"].path)
           .filter((F.col("event_ts") >= F.lit(t0)) & (F.col("event_ts") < F.lit(t1))))
    n = win.count()
    res = SparkGate("silver_window", BLOCKING_SILVER, SILVER_WINDOW_COLUMNS).validate(win, checked_rows=n)
    row = res.dq_row(layer="silver", table="silver.ais_position", run_kind="batch_window", batch_id=None,
                     failed_rows=sum(res.unexpected_counts.values()))
    spark.createDataFrame([row], schema=GOLD_DQ["dq_results"].ddl).write.format("delta").mode("append") \
        .save(GOLD_DQ["dq_results"].path)
    ServingDB().insert_dq(row)
    print("GX_WINDOW", json.dumps({"window": [str(t0), str(t1)], "rows": n, "blocking_failed": res.blocking_failed,
                                   "failed": res.failed_expectations}))
    spark.stop()
    return 1 if res.blocking_failed else 0


if __name__ == "__main__":
    sys.exit(main())
