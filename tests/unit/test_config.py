import pytest

from straitwatch.common.config import load_config, read_secret


def test_aoi_has_ingest_and_analysis_boxes():
    aoi = load_config("aoi")
    ib, ab = aoi["ingest_bbox"], aoi["aoi"]["bbox"]
    # analysis box is inside the ingestion box (ADR-002)
    assert ib["lat_min"] <= ab["lat_min"] and ab["lat_max"] <= ib["lat_max"]
    assert ib["lon_min"] <= ab["lon_min"] and ab["lon_max"] <= ib["lon_max"]
    assert ab["lon_min"] < aoi["gates"]["g1_meridian"]["lon"] < ab["lon_max"]


def test_sources_listed():
    assert {"ais_live", "ais_replay", "ais_history_dk", "weather_marine", "portops_cdc", "reference"} <= set(
        load_config("sources"))


def test_secret_from_env(monkeypatch):
    monkeypatch.setenv("NOT_A_REAL_SECRET_XYZ", "v")
    assert read_secret("not_a_real_secret_xyz") == "v"
    with pytest.raises(KeyError):
        read_secret("missing_secret_abc")
