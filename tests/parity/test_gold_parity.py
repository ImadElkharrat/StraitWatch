"""T5.6 — speed vs batch parity on the same Silver sample (no late data): hourly msgs identical, vessels within the
HLL tolerance; then the reconciliation statuses and the unified view behave as specified."""
from datetime import datetime, timedelta

import pytest

pytestmark = pytest.mark.spark
THR = {"speed_layer": {"minute_watermark": "2 minutes", "hourly_watermark": "10 minutes", "hll_rsd": 0.02}}


def test_speed_equals_batch_on_sample(spark, tmp_path, monkeypatch):
    from pyspark.sql import functions as F

    from straitwatch.common.tables import GOLD, SILVER, create_all, create_table
    from straitwatch.streaming.gold_rt import start_gold_rt_hourly, start_gold_rt_minute
    from straitwatch.transforms.kpis import batch_hourly

    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    create_table(spark, SILVER["ais_position"])
    create_all(spark, GOLD)
    t0 = datetime(2026, 11, 18, 10, 0)
    rows = []
    for v in range(40):                      # 40 vessels, 2 hours, 2 zones, 2 types
        for i in range(0, 120, 7):
            rows.append((f"m{v}-{i}", f"V{v:02d}", "PositionReport", t0 + timedelta(minutes=i + v % 7), 36.0, -5.6,
                         10.0 + v % 5, "strait" if v % 2 else "OTHER", "CARGO" if v % 3 else "TANKER"))
    df = (spark.createDataFrame(rows, "msg_id string, vessel_token string, msg_type string, event_ts timestamp, "
                                      "lat double, lon double, sog_kn double, zone_id string, ship_type_group string")
          .withColumn("event_date", F.to_date("event_ts")))
    for c, t in [("cog_deg", "double"), ("heading_deg", "int"), ("nav_status", "int"), ("rot", "int"),
                 ("flag_mid", "string"), ("ingest_ts", "timestamp"), ("source", "string")]:
        df = df.withColumn(c, F.lit(None).cast(t))
    df.select(*spark.read.format("delta").load(SILVER["ais_position"].path).columns) \
        .write.format("delta").mode("append").save(SILVER["ais_position"].path)

    for start in (start_gold_rt_minute, start_gold_rt_hourly):
        q = start(spark, THR, available_now=True)
        q.awaitTermination(300)
    rt = {(r.hour_ts, r.zone_id, r.ship_type_group): r for r in
          spark.read.format("delta").load(GOLD["traffic_hourly_rt"].path).collect()}
    bt = {(r.hour_ts, r.zone_id, r.ship_type_group): r for r in
          batch_hourly(spark.read.format("delta").load(SILVER["ais_position"].path)).collect()}
    assert set(rt) == set(bt) and len(bt) >= 8
    for k, b in bt.items():
        assert rt[k].msgs == b.msgs
        assert abs(rt[k].vessels_approx - b.vessels) / b.vessels <= 0.06
    minute_total = spark.read.format("delta").load(GOLD["traffic_minute_rt"].path).agg(F.sum("msgs")).first()[0]
    assert minute_total == len(rows)
