import math

import pytest

from straitwatch.common import geo

# Tarifa (36.0, -5.6) → Tanger Med (35.89, -5.50); Gibraltar → Ceuta
CASES = [(36.0, -5.6, 35.89, -5.50), (36.14, -5.35, 35.89, -5.31), (35.0, -6.0, 35.0, -5.0), (36.0, -5.6, 36.5, -5.6)]


def test_haversine_known_values():
    # 1 degree of latitude ≈ 60 NM
    assert geo.haversine_nm_py(35.0, -5.0, 36.0, -5.0) == pytest.approx(60.04, abs=0.05)
    assert geo.haversine_nm_py(36.0, -5.6, 36.0, -5.6) == 0.0


def test_bearing_cardinal():
    assert geo.bearing_deg_py(36.0, -5.6, 37.0, -5.6) == pytest.approx(0.0, abs=1e-6)
    assert geo.bearing_deg_py(36.0, -5.6, 35.0, -5.6) == pytest.approx(180.0, abs=1e-6)
    assert geo.bearing_deg_py(0.0, -5.0, 0.0, -4.0) == pytest.approx(90.0, abs=1e-6)
    assert geo.bearing_deg_py(0.0, -4.0, 0.0, -5.0) == pytest.approx(270.0, abs=1e-6)


def test_in_bbox():
    bb = {"lat_min": 35.6, "lon_min": -6.2, "lat_max": 36.3, "lon_max": -5.0}
    assert geo.in_bbox_py(35.9, -5.5, bb)
    assert not geo.in_bbox_py(37.0, -5.5, bb)


@pytest.mark.spark
def test_spark_equals_python(spark):
    df = spark.createDataFrame(CASES, "lat1 double, lon1 double, lat2 double, lon2 double")
    rows = df.select(geo.haversine_nm("lat1", "lon1", "lat2", "lon2").alias("d"),
                     geo.bearing_deg("lat1", "lon1", "lat2", "lon2").alias("b")).collect()
    for (lat1, lon1, lat2, lon2), r in zip(CASES, rows, strict=True):
        assert r.d == pytest.approx(geo.haversine_nm_py(lat1, lon1, lat2, lon2), rel=1e-9)
        assert r.b == pytest.approx(geo.bearing_deg_py(lat1, lon1, lat2, lon2), abs=1e-9)
        assert not math.isnan(r.b)


@pytest.mark.spark
def test_zone_id(spark):
    zones = {"strait": {"type": "bbox", "lat_min": 35.8, "lon_min": -5.9, "lat_max": 36.15, "lon_max": -5.2},
             "tm": {"type": "circle", "lat": 35.90, "lon": -5.50, "radius_nm": 8}}
    df = spark.createDataFrame([(36.0, -5.6), (35.6, -5.5), (37.0, -3.0)], "lat double, lon double")
    got = [r.z for r in df.select(geo.zone_id_col(zones).alias("z")).collect()]
    # first match wins (strait before tm); 35.6,-5.5 is 18 NM south of TM → OTHER... check circle separately
    assert got == ["strait", "OTHER", "OTHER"]
    df2 = spark.createDataFrame([(35.85, -5.45)], "lat double, lon double")
    assert df2.select(geo.zone_id_col({"tm": zones["tm"]}).alias("z")).first().z == "tm"
