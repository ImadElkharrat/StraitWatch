"""T4.1 / T4.2 — parsing and cleaning on real + dirty fixtures; no exception on dirty data (ANSI mode on)."""
import json
from pathlib import Path

import pytest

pytestmark = pytest.mark.spark
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "ais_bronze_sample.ndjson"
ZONES = {"strait": {"type": "bbox", "lat_min": 35.80, "lon_min": -5.90, "lat_max": 36.15, "lon_max": -5.20}}


@pytest.fixture(scope="module")
def bronze(spark):
    from pyspark.sql import functions as F

    lines = FIXTURE.read_text(encoding="utf-8").splitlines()
    return (spark.createDataFrame([(x, i) for i, x in enumerate(lines)], "payload string, kafka_offset bigint")
            .withColumn("source", F.lit("test")).withColumn("ingest_ts", F.current_timestamp())
            .withColumn("kafka_topic", F.lit("ais.raw")).withColumn("kafka_partition", F.lit(0))
            .withColumn("source_file", F.lit(None).cast("string")).withColumn("mmsi_token", F.lit(None).cast("string")))


@pytest.fixture(scope="module")
def cleaned(spark, bronze):
    from straitwatch.transforms.clean_ais import clean_positions
    from straitwatch.transforms.parse_ais import parse_positions

    return clean_positions(parse_positions(bronze), "pep", ZONES).cache()


def test_spark_session_is_ansi(spark):
    assert spark.conf.get("spark.sql.ansi.enabled") == "true"


def test_parse_routes_types(bronze):
    from straitwatch.transforms.parse_ais import parse_positions, parse_statics

    p = parse_positions(bronze)
    assert p.filter("parse_ok").count() == 249 + 3 + 6 + 1  # positions + class B + 6 dirty variants + duplicate
    assert p.filter("not parse_ok").count() == 1            # malformed JSON kept for quarantine
    assert p.filter("msg_type = 'SubscriptionConfirmation'").count() == 0
    st = parse_statics(bronze)
    assert st.count() == 44 + 3
    r = st.filter("msg_type = 'ShipStaticData' and imo is not null").first()
    assert r.length_m > 0 and r.ship_type is not None and r.name


def test_sentinels_to_null_and_reasons(cleaned):
    from pyspark.sql import functions as F

    rows = cleaned.collect()
    by_reason = {}
    for r in rows:
        for x in r.dq_reasons:
            by_reason[x] = by_reason.get(x, 0) + 1
    assert by_reason == {"parse_error": 1,  # malformed JSON: its only reason
                         "missing_position": 1, "lat_out_of_range": 1, "lon_out_of_range": 1,
                         "invalid_mmsi": 1, "missing_event_ts": 1}
    s = cleaned.filter(F.col("time_utc_raw").contains(".123456789")).first()
    assert s.event_ts is not None and s.event_ts.microsecond == 123456   # 9 digits trimmed to 6
    assert (s.sog_kn, s.cog_deg, s.heading_deg, s.nav_status, s.rot) == (None, None, None, None, None)
    assert s.dq_reasons == []
    bad = cleaned.filter(F.col("lat_raw") == 95.5).first()
    assert bad.lat == 95.5  # invalid value kept for the gate (not silently nulled)


def test_ids_tokens_flag_zone(cleaned):
    from straitwatch.common.hashing import token_py

    good = cleaned.filter("size(dq_reasons) = 0")
    assert good.count() == good.select("msg_id").distinct().count() + 1  # the duplicate shares its msg_id
    r = good.filter("mmsi is not null").first()
    assert r.vessel_token == token_py("pep", r.mmsi) and r.flag_mid == r.mmsi[:3]
    assert {x.zone_id for x in good.select("zone_id").distinct().collect()} <= {"strait", "OTHER"}


def test_dma_parser_same_contract(spark):
    from straitwatch.common.tables import DMA_COLS
    from straitwatch.transforms.clean_ais import clean_positions
    from straitwatch.transforms.parse_ais import parse_dma_positions

    base = dict.fromkeys(DMA_COLS, None)
    rows = [dict(base, timestamp="15/11/2026 10:00:01", type_of_mobile="Class A", mmsi="219000001",
                 latitude="55.1", longitude="11.2", sog="12.3", cog="90.1", heading="91"),
            dict(base, timestamp="15/11/2026 10:00:02", type_of_mobile="Base Station", mmsi="002190001",
                 latitude="55.1", longitude="11.2"),
            dict(base, timestamp="bad", type_of_mobile="Class B", mmsi="219000002", latitude="91",
                 longitude="181", sog="abc")]
    df = spark.createDataFrame([[r[c] for c in DMA_COLS] for r in rows], ", ".join(f"{c} string" for c in DMA_COLS))
    from pyspark.sql import functions as F
    df = (df.withColumn("source", F.lit("dma_history")).withColumn("source_file", F.lit("f.csv"))
          .withColumn("ingest_ts", F.current_timestamp()).withColumn("mmsi_token", F.lit(None).cast("string")))
    out = {r.mmsi: r for r in clean_positions(parse_dma_positions(df), "pep", ZONES).collect()}
    assert set(out) == {"219000001", "219000002"}  # base station filtered
    a = out["219000001"]
    assert (a.lat, a.lon, a.sog_kn, a.heading_deg, str(a.event_ts)) == (55.1, 11.2, 12.3, 91, "2026-11-15 10:00:01")
    b = out["219000002"]
    assert sorted(b.dq_reasons) == ["missing_event_ts", "missing_position"] and b.sog_kn is None
    assert json.loads(a.payload)["mmsi"] == "219000001"


def test_distinct_malformed_payloads_keep_distinct_ids(spark):
    from pyspark.sql import functions as F

    from straitwatch.transforms.clean_ais import clean_positions
    from straitwatch.transforms.parse_ais import parse_positions

    b = (spark.createDataFrame([("{not json 1",), ("{not json 2",), ("{not json 1",)], "payload string")
         .withColumn("source", F.lit("t")).withColumn("ingest_ts", F.current_timestamp()))
    c = clean_positions(parse_positions(b), "pep", ZONES)
    assert c.select("msg_id").distinct().count() == 2  # same bad payload twice = 1 id, different ones = 2 ids
    assert {tuple(r.dq_reasons) for r in c.collect()} == {("parse_error",)}
