"""T0.2 / T0.4 tools: spike statistics and recorder rotation (offline)."""
import gzip
import json
from datetime import datetime, timezone

from record_ais import HourlyWriter
from spike_ais import Stats, parse_time_utc

UTC = timezone.utc


def _m(i):
    return json.dumps({"MessageType": "PositionReport", "MetaData": {"MMSI": i, "latitude": 35.9, "longitude": -5.6,
                                                                     "time_utc": "2026-11-18 10:00:00.1 +0000 UTC"}})


def test_parse_time_utc():
    assert parse_time_utc("2026-11-18 10:00:00.123456789 +0000 UTC") == datetime(2026, 11, 18, 10, tzinfo=UTC)
    assert parse_time_utc("") is None and parse_time_utc("garbage") is None


def test_spike_stats():
    s = Stats()
    for i in range(20):
        s.add(_m(224000000 + i % 5), datetime(2026, 11, 18, 10, 0, 5, tzinfo=UTC))
    s.add("not json", datetime.now(UTC))
    r = s.report(2.0)
    assert (r["messages"], r["bad_json"], r["distinct_mmsi"], r["delay_s"]["p50"]) == (21, 1, 5, 5.0)


def test_recorder_hourly_rotation(tmp_path):
    w = HourlyWriter(tmp_path)
    for i in range(3):
        w.write(_m(i), datetime(2026, 11, 18, 10, 59, tzinfo=UTC))
    w.write("not json", datetime(2026, 11, 18, 10, 59, 30, tzinfo=UTC))
    for i in range(2):
        w.write(_m(i), datetime(2026, 11, 18, 11, 0, 1, tzinfo=UTC))
    w.rotate(None)
    f11 = tmp_path / "2026/11/18/ais_20261118T11.ndjson.gz"
    assert len(gzip.open(tmp_path / "2026/11/18/ais_20261118T10.ndjson.gz", "rt").read().splitlines()) == 4
    assert (tmp_path / "coverage.csv").read_text().splitlines()[1:] == ["20261118T10,4,3,0", "20261118T11,2,2,0"]
    w2 = HourlyWriter(tmp_path)  # restart inside the same hour appends
    w2.write(_m(9), datetime(2026, 11, 18, 11, 5, tzinfo=UTC))
    w2.rotate(None)
    assert len(gzip.open(f11, "rt").read().splitlines()) == 3
