"""T4.5 — CDC apply: ordering by ts_ms, deletes, tombstones, data minimisation, replay gives the same state."""
import json

import pytest

pytestmark = pytest.mark.spark


def env(op, before, after, ts, off):
    return (json.dumps({"before": before, "after": after, "op": op, "ts_ms": ts}), off)


CALL = {"call_id": 1, "mmsi": 224000000, "port": "MAPTM", "declared_eta": "2026-11-18T12:00:00Z", "berth": "TC1",
        "status": "EXPECTED", "master_name": "Jane Doe", "agent_email": "Agent@Example.org",
        "created_at": "2026-11-18T10:00:00Z", "updated_at": "2026-11-18T10:00:00Z"}


def bronze(spark, rows):
    return spark.createDataFrame(rows + [(None, 999)], "payload string, kafka_offset bigint")  # + a tombstone


@pytest.fixture()
def lake(tmp_path, monkeypatch, spark):
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    from straitwatch.common.tables import SILVER, create_table
    create_table(spark, SILVER["port_calls"])
    return tmp_path


def test_latest_change_and_minimisation(spark):
    from straitwatch.common.hashing import token_py
    from straitwatch.streaming.silver_cdc import latest_changes

    upd = dict(CALL, status="ARRIVED", updated_at="2026-11-18T11:00:00Z")
    rows = [env("c", None, CALL, 100, 1), env("u", CALL, upd, 200, 2), env("u", CALL, dict(CALL, berth="X"), 150, 3)]
    out = latest_changes(bronze(spark, rows), "port_calls", "pep").collect()
    assert len(out) == 1 and out[0].status == "ARRIVED" and out[0].source_ts_ms == 200
    assert out[0].vessel_token == token_py("pep", 224000000)
    assert out[0].agent_ref == token_py("pep", "agent@example.org")  # lower-cased, pseudonymised
    assert not {"master_name", "agent_email", "mmsi"} & set(out[0].asDict())


def test_apply_insert_update_delete_and_replay(spark, lake):
    from straitwatch.common.tables import SILVER
    from straitwatch.streaming.silver_cdc import apply_cdc

    call2 = dict(CALL, call_id=2, mmsi=224000001)
    b1 = bronze(spark, [env("c", None, CALL, 100, 1), env("c", None, call2, 101, 2)])
    b2 = bronze(spark, [env("u", CALL, dict(CALL, status="BERTHED"), 200, 3), env("d", call2, None, 201, 4)])
    apply_cdc(spark, b1, "port_calls", "pep")
    apply_cdc(spark, b2, "port_calls", "pep")
    state = lambda: sorted((r.call_id, r.status) for r in  # noqa: E731
                           spark.read.format("delta").load(SILVER["port_calls"].path).collect())
    assert state() == [(1, "BERTHED")]
    # replaying Bronze from the start (b1 then b2) must rebuild exactly the same state:
    apply_cdc(spark, b1, "port_calls", "pep")
    assert (1, "BERTHED") in state()  # older 'c' (ts 100) never rolls back the newer update (ts 200)
    apply_cdc(spark, b2, "port_calls", "pep")
    assert state() == [(1, "BERTHED")]
