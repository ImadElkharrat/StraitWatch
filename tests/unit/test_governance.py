"""WP9 — governance rules that must not regress: erasure scope, column tags, access view."""
from __future__ import annotations

import pytest

from straitwatch.common.tables import ALL_TABLES, GOLD, column_tags, columns, token_tables


def test_erasure_scope_covers_every_table_with_a_subject_token():
    scope = {t.name for t, _ in token_tables()}
    expected = {t.name for t in ALL_TABLES.values()
                if {"vessel_token", "mmsi_token"} & set(columns(t))}
    assert scope == expected
    # plan B11 list is included (and extended: transits, port calls, registry, DMA archive)
    for name in ("bronze.ais_raw", "silver.ais_position", "silver.ais_static", "silver.ais_quarantine",
                 "gold.vessel_last_position", "gold.anomaly_events", "gold.eta_predictions", "gold.eta_training_set",
                 "gold.transits", "silver.port_calls", "silver.vessel_registry"):
        assert name in scope
    # the request log keeps its pseudonymous token on purpose (accountability) → not erased
    assert "silver.erasure_requests" not in scope


def test_column_tags():
    raw = column_tags(ALL_TABLES["ais_raw"] if "ais_raw" in ALL_TABLES else
                      next(t for t in ALL_TABLES.values() if t.name == "bronze.ais_raw"))
    assert raw["payload"] == "PII" and raw["kafka_key"] == "PII" and raw["mmsi_token"] == "Pseudonymous"
    pos = column_tags(next(t for t in ALL_TABLES.values() if t.name == "silver.ais_position"))
    assert pos == {"vessel_token": "Pseudonymous"}          # pseudonymised layer: no raw identifier left
    for t in ALL_TABLES.values():
        if t.pii_level != "personal":
            assert "PII" not in column_tags(t).values(), t.name


def test_every_gold_table_has_owner_and_description():
    for t in GOLD.values():
        assert t.owner.startswith("role-") and len(t.description) > 20, t.name


def test_bronze_ais_raw_is_personal():
    assert next(t for t in ALL_TABLES.values() if t.name == "bronze.ais_raw").pii_level == "personal"


@pytest.mark.spark
def test_cdc_condition_only_accepts_integers():
    from straitwatch.batch.erasure import cdc_condition

    assert "'209106000'" in cdc_condition(209106000)
    with pytest.raises(ValueError):
        cdc_condition("1 OR 1=1")


@pytest.mark.spark
def test_optout_drops_opposed_subjects_and_keeps_rows_without_token(spark):
    from straitwatch.common.optout import drop_optout

    df = spark.createDataFrame([("a", "t1"), ("b", "t2"), ("c", None)], "id string, mmsi_token string")
    assert sorted(r.id for r in drop_optout(df, ["t1"]).collect()) == ["b", "c"]
    assert drop_optout(df, []).count() == 3          # empty list → unchanged


@pytest.mark.spark
def test_bronze_ais_writer_applies_the_list_on_every_batch(spark, tmp_path, monkeypatch):
    from straitwatch.common import tables
    from straitwatch.streaming import bronze

    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    tables.create_table(spark, tables.BRONZE["ais_raw"])
    current = {"list": []}
    write = bronze.ais_batch_writer(lambda: current["list"])
    cols = tables.BRONZE["ais_raw"].ddl
    rows = [("p", "s", "k", "ais.raw", 0, 1, None, None, None, "tok_x", None),
            ("p", "s", "k", "ais.raw", 0, 2, None, None, None, "tok_y", None)]
    write(spark.createDataFrame(rows, cols), 0)
    current["list"] = ["tok_x"]                       # erasure happens between two micro-batches
    write(spark.createDataFrame(rows, cols), 1)
    write(spark.createDataFrame(rows, cols), 1)       # replayed batch → idempotent
    out = spark.read.format("delta").load(tables.BRONZE["ais_raw"].path)
    assert out.count() == 3 and out.filter("mmsi_token = 'tok_x'").count() == 1
