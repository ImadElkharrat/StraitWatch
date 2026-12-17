"""T2.6 — injector produces the expected counts (fixture, no Kafka)."""
import json
from datetime import datetime, timezone

import pytest

from inject_late_data import plan_injection, shift_time_utc

NOW = datetime(2026, 11, 18, 12, 0, tzinfo=timezone.utc)


def fixture(n=200):
    return [{"MessageType": "PositionReport",
             "MetaData": {"MMSI": 224000000 + i % 20, "latitude": 35.9, "longitude": -5.6,
                          "time_utc": "2026-11-18 10:00:00.1 +0000 UTC"},
             "Message": {"PositionReport": {"UserID": 224000000 + i % 20, "Latitude": 35.9, "Longitude": -5.6,
                                            "Sog": 12.0}}} for i in range(n)]


def test_shift_time_keeps_format():
    assert shift_time_utc("2026-11-18 10:00:00.123456789 +0000 UTC", 30) == "2026-11-18 09:30:00.123456789 +0000 UTC"
    assert shift_time_utc("garbage", 5) == "garbage"


def test_expected_counts():
    p = plan_injection(fixture(200), late_pct=10, dup_pct=5, ooo_pct=5, bad_coords_pct=5, malformed_pct=2,
                       seed=1, now=NOW)
    c = p.counts
    assert (c["late"], c["duplicate"], c["out_of_order"], c["bad_coords"], c["malformed"]) == (20, 10, 10, 10, 4)
    assert c["duplicate_copy"] == 10 and c["none"] == 200 - 54
    assert len(p.messages) == 200 + 10  # duplicates add one copy each
    assert sum(1 for o in p.messages if o.defect == "malformed") == 4


def test_defects_are_real():
    p = plan_injection(fixture(100), late_pct=20, bad_coords_pct=20, malformed_pct=10, seed=3, now=NOW)
    for o in p.messages:
        if o.defect == "malformed":
            with pytest.raises(json.JSONDecodeError):
                json.loads(o.value)
            continue
        m = json.loads(o.value)
        ts = datetime.strptime(m["MetaData"]["time_utc"][:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        lag_min = (NOW - ts).total_seconds() / 60
        if o.defect == "late":
            assert 10 <= lag_min <= 45
        elif o.defect == "bad_coords":
            lat, lon = m["MetaData"]["latitude"], m["MetaData"]["longitude"]
            assert not (-90 <= lat <= 90 and -180 <= lon <= 180)
            assert m["Message"]["PositionReport"]["Latitude"] == lat
        else:
            assert lag_min < 1  # refreshed to "now"


def test_out_of_order_and_determinism():
    a = plan_injection(fixture(100), ooo_pct=20, seed=5, now=NOW)
    b = plan_injection(fixture(100), ooo_pct=20, seed=5, now=NOW)
    assert [o.value for o in a.messages] == [o.value for o in b.messages]
    assert len(a.messages) == 100
    assert sum(1 for o in a.messages if o.defect == "out_of_order") == 20
    # unique id per message: the published order must contain inversions, and only held messages move
    msgs = fixture(100)
    for i, m in enumerate(msgs):
        m["MetaData"]["MMSI"] = 224000000 + i
    p = plan_injection(msgs, ooo_pct=20, seed=5, now=NOW)
    order = [json.loads(o.value)["MetaData"]["MMSI"] - 224000000 for o in p.messages]
    assert sorted(order) == list(range(100))
    inversions = sum(1 for x, y in zip(order, order[1:], strict=False) if x > y)
    assert inversions > 0
    in_order = [i for i, o in zip(order, p.messages, strict=True) if o.defect != "out_of_order"]
    assert in_order == sorted(in_order)


def test_too_many_defects():
    with pytest.raises(ValueError):
        plan_injection(fixture(10), late_pct=60, dup_pct=60, now=NOW)
