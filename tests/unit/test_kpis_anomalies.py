"""T5.2 / T5.5 — transits on synthetic trajectories, congestion, each anomaly rule fires exactly once, status rules."""
from datetime import datetime, timedelta

import pytest

GATE = {"lon": -5.60, "lat_min": 35.85, "lat_max": 36.12}
T0 = datetime(2026, 11, 18, 10, 0)
SCHEMA = "vessel_token string, event_ts timestamp, lat double, lon double, sog_kn double, zone_id string, " \
         "ship_type_group string"


def track(v, lat, lons, step_min=5, sog=12.0, zone="strait", t0=T0):
    return [(v, t0 + timedelta(minutes=i * step_min), lat if not isinstance(lat, list) else lat[i], lon, sog, zone,
             "CARGO") for i, lon in enumerate(lons)]


@pytest.mark.spark
def test_gate_crossings_directions_and_guards(spark):
    from straitwatch.transforms.kpis import gate_crossings, hourly_transits

    rows = (track("EB", 36.0, [-5.70, -5.65, -5.58, -5.52])                  # eastbound once
            + track("WB", 35.95, [-5.50, -5.55, -5.62, -5.70])               # westbound once
            + track("NOX", 36.0, [-5.80, -5.75, -5.70])                      # never reaches the gate
            + track("SOUTH", 35.50, [-5.70, -5.50])                          # crosses the meridian outside the gate
            + track("GAP", 36.0, [-5.70, -5.50], step_min=30))               # crossing hidden by a 30-min gap
    cr = gate_crossings(spark.createDataFrame(rows, SCHEMA), GATE, max_gap_min=20).collect()
    assert sorted((r.vessel_token, r.direction) for r in cr) == [("EB", "EB"), ("WB", "WB")]
    assert all(GATE["lat_min"] <= r.cross_lat <= GATE["lat_max"] for r in cr)
    h = hourly_transits(spark.createDataFrame(cr)).collect()
    assert sum(r.transits_eb for r in h) == 1 and sum(r.transits_wb for r in h) == 1


@pytest.mark.spark
def test_batch_hourly_exact(spark):
    from straitwatch.transforms.kpis import batch_hourly

    rows = track("A", 36.0, [-5.7, -5.6, -5.5]) + track("B", 36.0, [-5.7, -5.6])
    r = batch_hourly(spark.createDataFrame(rows, SCHEMA)).collect()
    assert len(r) == 1 and r[0].msgs == 5 and r[0].vessels == 2 and r[0].avg_sog_kn == 12.0


@pytest.mark.spark
def test_congestion_index(spark):
    from straitwatch.transforms.kpis import congestion

    rows = []
    for d in range(3):  # same hour-of-week? no: 3 consecutive hours, each with a different number of stopped ships
        for v in range(d + 1):
            rows.append((f"V{d}{v}", T0 + timedelta(hours=d, minutes=v), 35.9, -5.5, 0.2, "tanger_med_approach",
                         "CARGO"))
    rows.append(("MOVING", T0, 35.9, -5.5, 8.0, "tanger_med_approach", "CARGO"))
    c = {r.hour_ts.hour: r for r in congestion(spark.createDataFrame(rows, SCHEMA), "tanger_med_approach", 1.0,
                                               0.9).collect()}
    assert [c[h].stopped_vessels for h in (10, 11, 12)] == [1, 2, 3]
    assert all(c[h].congestion_index == 1.0 for h in c)  # one sample per hour-of-week → index = 1


@pytest.mark.spark
def test_each_anomaly_rule_fires_exactly_once(spark):
    from pyspark.sql import functions as F

    from straitwatch.transforms.anomalies import ais_silence, loitering, position_jumps

    rows = (track("JUMP", [36.0, 36.5, 36.501], [-5.5, -5.5, -5.5], step_min=1)       # 30 NM in 1 min
            + track("SMOOTH", 36.0, [-5.70, -5.68, -5.66], step_min=5)               # 12 kn, normal
            + track("LOITER", 35.70, [-5.90] * 9, step_min=10, sog=0.2)              # 80 min stopped at sea
            + track("ANCHOR", 35.89, [-5.50] * 9, step_min=10, sog=0.2)              # stopped in the anchorage
            + track("SHORT", 35.60, [-6.00] * 4, step_min=10, sog=0.2))              # only 30 min
    pos = spark.createDataFrame(rows, SCHEMA)
    j = position_jumps(pos, max_kn=60, min_nm=1.0).collect()
    assert [r.vessel_token for r in j] == ["JUMP"] and '"implied_kn"' in j[0].details
    lo = loitering(pos, ports=[(35.885, -5.50), (35.788, -5.808)],
                   anchorage={"lat": 35.90, "lon": -5.50, "radius_nm": 8}, max_sog=1.0, min_minutes=60,
                   port_radius_nm=2.0, max_gap_min=20).collect()
    assert [r.vessel_token for r in lo] == ["LOITER"]
    last = spark.createDataFrame([("SILENT", T0, 36.0, -5.6, 10.0), ("STOPPED", T0, 36.0, -5.6, 0.5),
                                  ("RECENT", T0 + timedelta(minutes=29), 36.0, -5.6, 10.0)],
                                 "vessel_token string, event_ts timestamp, lat double, lon double, sog_kn double")
    s = ais_silence(last, F.lit(T0 + timedelta(minutes=30)), silence_min=15, min_sog=3.0).collect()
    assert [r.vessel_token for r in s] == ["SILENT"]
    # deterministic ids → re-running the rules gives the same event ids (idempotent MERGE)
    assert position_jumps(pos, 60, 1.0).first().event_id == j[0].event_id


def test_reconciliation_status_rules():
    from straitwatch.batch.reconcile import status

    thr = {"msgs": {"ok": 0.01, "warn": 0.03}, "vessels": {"ok": 0.03, "warn": 0.06}}
    assert status("msgs", 1000, 1000, thr)[0] == "OK"
    assert status("msgs", 900, 1000, thr)[0] == "WARN"          # speed undercount = late data (expected)
    assert status("msgs", 1020, 1000, thr)[0] == "WARN"
    assert status("msgs", 1100, 1000, thr)[0] == "FAIL"         # batch lost data
    assert status("vessels", 102, 100, thr)[0] == "OK"          # HLL tolerance
    assert status("msgs", 0, 0, thr)[0] == "OK" and status("msgs", 5, 0, thr)[0] == "FAIL"
