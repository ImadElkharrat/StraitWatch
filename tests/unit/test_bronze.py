"""WP3 Bronze: Kafka → Bronze mapping, table creation with governance properties, idempotent CDC writes."""
from datetime import datetime

import pytest

pytestmark = pytest.mark.spark

KAFKA_SCHEMA = ("key binary, value binary, topic string, partition int, offset bigint, timestamp timestamp, "
                "headers array<struct<key:string, value:binary>>")


@pytest.fixture()
def lake(tmp_path, monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    return tmp_path


def kafka_rows(spark, rows):
    return spark.createDataFrame(rows, KAFKA_SCHEMA)


def test_kafka_to_bronze_columns_and_token(spark):
    from straitwatch.common.hashing import token_py
    from straitwatch.streaming.bronze import kafka_to_bronze

    ts = datetime(2026, 11, 18, 12, 0)
    df = kafka_rows(spark, [
        (b"224000000", b'{"a":1}', "ais.raw", 0, 10, ts, [("source", b"replay")]),
        (b"224000001", b'{"a":2}', "ais.raw", 1, 11, ts, []),                       # no header → default
        (b"", b'{"MessageType":"SubscriptionConfirmation"}', "ais.raw", 2, 12, ts, None),  # empty key, null headers
    ])
    out = {r.kafka_offset: r for r in kafka_to_bronze(df, pepper="p", default_source="aisstream").collect()}
    assert out[10].source == "replay" and out[11].source == "aisstream" and out[12].source == "aisstream"
    assert out[10].mmsi_token == token_py("p", "224000000")
    assert out[12].kafka_key is None and out[12].mmsi_token is None
    assert out[10].payload == '{"a":1}' and out[10].ingest_date is not None and out[10].source_file is None


def test_tombstone_kept(spark):
    from straitwatch.streaming.bronze import kafka_to_bronze

    df = kafka_rows(spark, [(b'{"call_id":7}', None, "portops.public.port_calls", 0, 5, datetime(2026, 11, 18), [])])
    r = kafka_to_bronze(df).first()
    assert r.payload is None and r.kafka_key == '{"call_id":7}'
    assert "mmsi_token" not in r.asDict() and "source" not in r.asDict()


def test_create_tables_with_properties(spark, lake):
    from straitwatch.common.tables import BRONZE, create_table

    t = BRONZE["portops_cdc_port_calls"]
    create_table(spark, t)
    create_table(spark, t)  # idempotent
    props = {r.key: r.value for r in spark.sql(f"SHOW TBLPROPERTIES delta.`{t.path}`").collect()}
    assert props["straitwatch.pii_level"] == "personal" and props["straitwatch.layer"] == "bronze"
    assert props["straitwatch.owner"] == "role-A" and props["straitwatch.description"].startswith("Debezium")
    assert props["delta.autoOptimize.autoCompact"] == "true"
    parts = spark.sql(f"DESCRIBE DETAIL delta.`{t.path}`").first().partitionColumns
    assert list(parts) == ["ingest_date"]


def test_cdc_writer_is_idempotent(spark, lake):
    from straitwatch.common.tables import BRONZE, create_all
    from straitwatch.streaming.bronze import cdc_batch_writer, kafka_to_bronze

    create_all(spark, {k: v for k, v in BRONZE.items() if k.startswith("portops_cdc")})
    ts = datetime(2026, 11, 18)
    batch = kafka_to_bronze(kafka_rows(spark, [
        (b'{"mmsi":1}', b'{"op":"c"}', "portops.public.vessel_registry", 0, 0, ts, []),
        (b'{"call_id":1}', b'{"op":"c"}', "portops.public.port_calls", 0, 0, ts, []),
        (b'{"call_id":1}', b'{"op":"d"}', "portops.public.port_calls", 0, 1, ts, []),
        (b'{"call_id":1}', None, "portops.public.port_calls", 0, 2, ts, []),
    ]))
    w = cdc_batch_writer("test")
    w(batch, 0)
    w(batch, 0)  # same batch replayed after a crash → skipped
    count = lambda t: spark.read.format("delta").load(BRONZE[t].path).count()  # noqa: E731
    assert count("portops_cdc_vessel_registry") == 1
    assert count("portops_cdc_port_calls") == 3
    assert count("portops_cdc_erasure_requests") == 0
    w(batch, 1)  # next batch id → written
    assert count("portops_cdc_port_calls") == 6
