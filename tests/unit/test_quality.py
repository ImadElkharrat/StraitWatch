"""T4.4 — Great Expectations gate agrees with the Spark rules (same reasons, same failing rows)."""
from pathlib import Path

import pytest

pytestmark = pytest.mark.spark
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "ais_bronze_sample.ndjson"
ZONES = {"strait": {"type": "bbox", "lat_min": 35.80, "lon_min": -5.90, "lat_max": 36.15, "lon_max": -5.20}}


@pytest.fixture(scope="module")
def parsed_clean(spark):
    from pyspark.sql import functions as F

    from straitwatch.transforms.clean_ais import clean_positions
    from straitwatch.transforms.parse_ais import parse_positions

    lines = FIXTURE.read_text(encoding="utf-8").splitlines()
    b = (spark.createDataFrame([(x,) for x in lines], "payload string")
         .withColumn("source", F.lit("t")).withColumn("ingest_ts", F.current_timestamp()))
    return clean_positions(parse_positions(b), "pep", ZONES).filter("parse_ok").dropDuplicates(["msg_id"]).cache()


def test_pandas_gate_matches_rules(parsed_clean):
    from straitwatch.quality.runner import PandasGate

    res = PandasGate("t1").validate(parsed_clean)
    rules = {r.msg_id: sorted(r.dq_reasons) for r in parsed_clean.filter("size(dq_reasons) > 0").collect()}
    assert res.failing == rules
    assert res.blocking_failed
    assert set(res.failed_expectations) == {"invalid_mmsi", "missing_event_ts", "missing_position",
                                            "lat_out_of_range", "lon_out_of_range"}
    row = res.dq_row(layer="silver", table="silver.ais_position", run_kind="stream", batch_id=1,
                     failed_rows=len(res.failing))
    assert row["checked_rows"] == parsed_clean.count() and row["blocking_failed"] is True
    assert 0 < row["success_pct"] < 100


def test_clean_batch_passes(parsed_clean):
    from straitwatch.quality.runner import PandasGate

    res = PandasGate("t2").validate(parsed_clean.filter("size(dq_reasons) = 0"))
    assert not res.blocking_failed and res.failing == {}


def test_spark_gate_summary_counts(parsed_clean):
    from straitwatch.quality.runner import SparkGate

    n = parsed_clean.count()
    res = SparkGate("t3").validate(parsed_clean, checked_rows=n)
    assert res.blocking_failed and res.failing == {}  # no row ids collected on the Spark engine
    assert res.unexpected_counts["lat_out_of_range"] == 1 and res.unexpected_counts["invalid_mmsi"] == 1
    assert res.unexpected_counts["missing_position"] == 2  # lat NULL and lon NULL counted per expectation
