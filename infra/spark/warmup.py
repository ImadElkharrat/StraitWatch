"""Build-time warm-up: forces Ivy to download Delta/Kafka/JDBC jars and checks Delta works."""
import tempfile

from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .getOrCreate())
p = tempfile.mkdtemp() + "/t"
spark.range(3).write.format("delta").save(p)
assert spark.read.format("delta").load(p).count() == 3
spark.stop()
print("WARMUP_OK")
