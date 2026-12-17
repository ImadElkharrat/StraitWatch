"""T4.3 / T5.6 — parity: the same Bronze sample through the STREAMING query (availableNow) and the BATCH backfill
gives set-equal Silver (by msg_id) and the same quarantine (msg_id + reasons)."""
from pathlib import Path

import pytest

pytestmark = pytest.mark.spark
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "ais_bronze_sample.ndjson"
ZONES = {"strait": {"type": "bbox", "lat_min": 35.80, "lon_min": -5.90, "lat_max": 36.15, "lon_max": -5.20}}


def _setup(spark, root, monkeypatch):
    from pyspark.sql import functions as F

    from straitwatch.common.tables import BRONZE, GOLD_DQ, SILVER, create_all, create_table

    monkeypatch.setenv("LAKEHOUSE_ROOT", str(root))
    create_table(spark, BRONZE["ais_raw"])
    create_all(spark, SILVER)
    create_all(spark, GOLD_DQ)
    lines = FIXTURE.read_text(encoding="utf-8").splitlines()
    b = (spark.createDataFrame([(x, i) for i, x in enumerate(lines)], "payload string, kafka_offset bigint")
         .select("payload", F.lit("test").alias("source"), F.lit(None).cast("string").alias("kafka_key"),
                 F.lit("ais.raw").alias("kafka_topic"), F.lit(0).alias("kafka_partition"), "kafka_offset",
                 F.current_timestamp().alias("kafka_ts"), F.current_timestamp().alias("ingest_ts"),
                 F.current_date().alias("ingest_date"), F.lit(None).cast("string").alias("mmsi_token"),
                 F.lit(None).cast("string").alias("source_file")))
    b.write.format("delta").mode("append").save(BRONZE["ais_raw"].path)


def _result(spark):
    from straitwatch.common.tables import SILVER

    pos = {r.msg_id: (r.ship_type_group, r.zone_id) for r in
           spark.read.format("delta").load(SILVER["ais_position"].path).collect()}
    q = {r.msg_id: tuple(sorted(r.dq_reasons)) for r in
         spark.read.format("delta").load(SILVER["ais_quarantine"].path).collect()}
    static = spark.read.format("delta").load(SILVER["ais_static"].path).filter("is_current").count()
    return pos, q, static


def test_stream_equals_batch(spark, tmp_path, monkeypatch):
    from straitwatch.common.tables import BRONZE
    from straitwatch.quality.runner import PandasGate, SparkGate
    from straitwatch.streaming.silver import Ctx, process_positions, process_statics, start_silver_ais

    # --- streaming path (GX pandas gate decides)
    _setup(spark, tmp_path / "stream", monkeypatch)
    q = start_silver_ais(Ctx(spark, "pep", ZONES, gate=PandasGate("ps")), available_now=True)
    q.awaitTermination(300)
    stream_pos, stream_q, stream_static = _result(spark)

    # --- batch path (Spark rules decide, GX SUMMARY validates)
    _setup(spark, tmp_path / "batch", monkeypatch)
    ctx = Ctx(spark, "pep", ZONES, gate=SparkGate("pb"), run_kind="batch")
    bronze = spark.read.format("delta").load(BRONZE["ais_raw"].path)
    process_statics(ctx, bronze)
    stats = process_positions(ctx, bronze)
    batch_pos, batch_q, batch_static = _result(spark)

    # 249 + 3 class B + the all-sentinels row (valid: sentinels → NULL); duplicate collapsed, 6 bad rows quarantined
    assert len(stream_pos) == 253
    assert stream_pos == batch_pos
    assert stream_q == batch_q and len(stream_q) == 6
    assert stream_static == batch_static > 0
    assert stats["quarantined"] == 6
    assert sum(1 for v in stream_pos.values() if v[0] != "UNKNOWN") > 0  # ship types joined from statics
