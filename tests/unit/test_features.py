"""T6.2 — ETA label and features on synthetic tracks; features never depend on future reports."""
from datetime import datetime, timedelta

import pytest

pytestmark = pytest.mark.spark
GATE = {"lon": -5.60, "lat_min": 35.85, "lat_max": 36.12}
T0 = datetime(2026, 11, 18, 10, 0)
SCHEMA = "vessel_token string, event_ts timestamp, lat double, lon double, sog_kn double, cog_deg double"


def track(v, lons, cog, step=5, lat=36.0, t0=T0, sog=12.0):
    return [(v, t0 + timedelta(minutes=i * step), lat, lon, sog, float(cog)) for i, lon in enumerate(lons)]


def labelled(spark, rows):
    from straitwatch.transforms.features import add_gate_features, add_gate_label

    df = add_gate_features(spark.createDataFrame(rows, SCHEMA), GATE)
    return {(r.vessel_token, r.event_ts): r for r in add_gate_label(df, GATE, 20, 120).collect()}


def test_labels_eastbound_westbound_noncrossing(spark):
    rows = (track("EB", [-5.80, -5.75, -5.70, -5.65, -5.58, -5.52], cog=90)       # crosses at the 5th report (20 min)
            + track("WB", [-5.40, -5.50, -5.62, -5.70], cog=270)                  # crosses at the 3rd report (10 min)
            + track("NOX", [-5.90, -5.85, -5.80], cog=90)                         # never crosses
            + track("GAP", [-5.70, -5.65], cog=90) + track("GAP", [-5.50], cog=90, t0=T0 + timedelta(minutes=60)))
    r = labelled(spark, rows)
    assert [r[("EB", T0 + timedelta(minutes=5 * i))].minutes_to_gate for i in range(6)] == [20, 15, 10, 5, 0, None]
    assert [r[("WB", T0 + timedelta(minutes=5 * i))].minutes_to_gate for i in range(4)] == [10, 5, 0, None]
    assert all(r[("NOX", T0 + timedelta(minutes=5 * i))].minutes_to_gate is None for i in range(3))
    # the GAP vessel reaches the other side only after a 55-min gap → no label (crossing not observed in-trip)
    assert all(x.minutes_to_gate is None for k, x in r.items() if k[0] == "GAP")
    eb0 = r[("EB", T0)]
    assert eb0.direction == "EB" and eb0.closing_speed_kn == pytest.approx(12.0)
    assert eb0.naive_eta_min == pytest.approx(0.20 * 60 * 0.8090 / 12 * 60, rel=0.01)  # 0.2° lon at 36°N ≈ 9.7 NM
    assert r[("WB", T0)].direction == "WB" and r[("WB", T0)].closing_speed_kn == pytest.approx(12.0)


def test_features_do_not_use_future_reports(spark):
    from straitwatch.transforms.features import NUM_FEATURES, add_gate_features

    rows = track("EB", [-5.80, -5.75, -5.70, -5.65, -5.58], cog=90)
    full = {r.event_ts: r for r in add_gate_features(spark.createDataFrame(rows, SCHEMA), GATE).collect()}
    for k in range(1, len(rows) + 1):  # recompute with only the past (k first reports)
        part = {r.event_ts: r for r in add_gate_features(spark.createDataFrame(rows[:k], SCHEMA), GATE).collect()}
        t = rows[k - 1][1]
        assert [part[t][f] for f in NUM_FEATURES] == [full[t][f] for f in NUM_FEATURES]


def test_dma_ship_type_mapping(spark):
    from pyspark.sql import functions as F

    from straitwatch.transforms.features import dma_ship_type_group

    df = spark.createDataFrame([("Cargo",), ("Tanker",), ("Passenger",), ("Fishing",), ("Tug",), ("Undefined",),
                                (None,), ("Sailing",), ("Dredging",)], "t string")
    got = [r.g for r in df.select(dma_ship_type_group(F.col("t")).alias("g")).collect()]
    assert got == ["CARGO", "TANKER", "PASSENGER", "FISHING", "TUG", "UNKNOWN", "UNKNOWN", "PLEASURE", "OTHER"]
