"""T1.3 smoke job: write + read a Delta table on the lakehouse volume, print count and DESCRIBE HISTORY.
Also checks that the Kafka source and the PostgreSQL JDBC driver are on the classpath (baked jars)."""
from __future__ import annotations

import sys

from pyspark.sql import functions as F

from straitwatch.common.config import lakehouse_root
from straitwatch.common.spark import get_spark


def main() -> int:
    spark = get_spark("straitwatch-smoke")
    path = f"{lakehouse_root()}/smoke"
    df = spark.range(0, 100_000).withColumn("ts", F.current_timestamp()).withColumn("bucket", F.col("id") % 10)
    df.write.format("delta").mode("append").partitionBy("bucket").save(path)
    n = spark.read.format("delta").load(path).count()
    print(f"SMOKE delta rows={n} path={path} master={spark.sparkContext.master}")
    spark.sql(f"DESCRIBE HISTORY delta.`{path}`").select("version", "timestamp", "operation").show(truncate=False)
    jvm = spark.sparkContext._jvm
    for cls in ("org.apache.spark.sql.kafka010.KafkaSourceProvider", "org.postgresql.Driver"):
        jvm.java.lang.Class.forName(cls)
        print(f"SMOKE class ok: {cls}")
    spark.stop()
    return 0 if n > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
