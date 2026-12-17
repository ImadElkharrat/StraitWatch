"""Lakehouse table catalogue: one place for path, schema, partitioning and governance properties.

Tables are created explicitly (idempotent) before any job writes to them, so every table carries the properties the
catalogue ingestion reads (plan §6.3, §7.1): straitwatch.owner/description/pii_level/layer.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from straitwatch.common.config import lakehouse_root

KAFKA_COLS = ("kafka_key STRING, kafka_topic STRING, kafka_partition INT, kafka_offset BIGINT, kafka_ts TIMESTAMP, "
              "ingest_ts TIMESTAMP, ingest_date DATE")
DMA_COLS = ["timestamp", "type_of_mobile", "mmsi", "latitude", "longitude", "navigational_status", "rot", "sog",
            "cog", "heading", "imo", "callsign", "name", "ship_type", "cargo_type", "width", "length",
            "type_of_position_fixing_device", "draught", "destination", "eta", "data_source_type", "a", "b", "c", "d"]
STREAMING_PROPS = {"delta.autoOptimize.optimizeWrite": "true", "delta.autoOptimize.autoCompact": "true"}


@dataclass(frozen=True)
class Table:
    name: str            # layer.table
    ddl: str             # column list
    owner: str
    description: str
    pii_level: str       # none | pseudonymous | personal
    partition_by: tuple = ()
    extra_props: dict = field(default_factory=dict)

    @property
    def layer(self) -> str:
        return self.name.split(".")[0]

    @property
    def path(self) -> str:
        layer, tbl = self.name.split(".")
        return f"{lakehouse_root()}/{layer}/{tbl}"

    def properties(self) -> dict:
        # namespaced: Spark reserves "owner" (set to the current user) — the catalogue reads straitwatch.*
        return {"straitwatch.owner": self.owner, "straitwatch.description": self.description,
                "straitwatch.pii_level": self.pii_level, "straitwatch.layer": self.layer, **self.extra_props}


BRONZE = {
    "ais_raw": Table(
        "bronze.ais_raw",
        f"payload STRING, source STRING, {KAFKA_COLS}, mmsi_token STRING, source_file STRING",
        "role-A", "AIS messages exactly as received (live, replay, injector, recording backfill). "
        "Lossless, append-only. The payload and the Kafka key hold the raw MMSI and ship name.",
        "personal", ("ingest_date",), STREAMING_PROPS),
    "ais_history_dk": Table(
        "bronze.ais_history_dk",
        ", ".join(f"{c} STRING" for c in DMA_COLS)
        + ", region STRING, source STRING, source_file STRING, ingest_ts TIMESTAMP, ingest_date DATE, "
        "mmsi_token STRING",
        "role-A", "Danish Maritime Authority AIS archive (S5, ADR-002) — raw CSV columns as strings. Never mixed into "
        "Gibraltar KPIs (region = 'denmark').", "personal", ("ingest_date",)),
    "weather_marine_raw": Table(
        "bronze.weather_marine_raw", f"payload STRING, source STRING, {KAFKA_COLS}",
        "role-A", "Open-Meteo marine forecasts per grid point (CC BY 4.0, 'Weather data by Open-Meteo.com').", "none",
        ("ingest_date",), STREAMING_PROPS),
    **{f"portops_cdc_{t}": Table(
        f"bronze.portops_cdc_{t}", f"payload STRING, {KAFKA_COLS}",
        "role-A", f"Debezium envelopes (before/after/op/ts_ms/source) for portops.public.{t}; tombstones kept "
        "(payload NULL).", "personal", ("ingest_date",), STREAMING_PROPS)
        for t in ("vessel_registry", "port_calls", "erasure_requests")},
    "ref_mid_flag": Table(
        "bronze.ref_mid_flag", "mid STRING, country STRING, source_file STRING, ingest_ts TIMESTAMP",
        "role-A", "Maritime Identification Digits → flag state (ITU).", "none"),
    "ref_ports": Table(
        "bronze.ref_ports", "payload STRING, source_file STRING, ingest_ts TIMESTAMP",
        "role-A", "Port reference (one raw CSV/JSON line per port).", "none"),
    "ref_zones": Table(
        "bronze.ref_zones", "zone_id STRING, zone_type STRING, definition STRING, source_file STRING, "
        "ingest_ts TIMESTAMP", "role-A", "AOI, gates and analysis zones from config/aoi.yaml.", "none"),
}


def create_table(spark, t: Table) -> None:
    """CREATE IF NOT EXISTS at the table path, then (re)apply properties — safe to call on every start."""
    from delta.tables import DeltaTable
    from pyspark.sql.types import StructType

    b = DeltaTable.createIfNotExists(spark).location(t.path).addColumns(StructType.fromDDL(t.ddl))
    if t.partition_by:
        b = b.partitionedBy(*t.partition_by)
    for k, v in t.properties().items():
        b = b.property(k, v)
    b.execute()
    props = ", ".join(f"'{k}' = '{v.replace(chr(39), '')}'" for k, v in t.properties().items())
    spark.sql(f"ALTER TABLE delta.`{t.path}` SET TBLPROPERTIES ({props})")


def create_all(spark, tables: dict[str, Table]) -> None:
    for t in tables.values():
        create_table(spark, t)


POSITION_DDL = ("msg_id STRING, vessel_token STRING, msg_type STRING, event_ts TIMESTAMP, event_date DATE, lat DOUBLE, "
                "lon DOUBLE, sog_kn DOUBLE, cog_deg DOUBLE, heading_deg INT, nav_status INT, rot INT, flag_mid STRING, "
                "zone_id STRING, ship_type_group STRING, ingest_ts TIMESTAMP, source STRING")

SILVER = {
    "ais_position": Table(
        "silver.ais_position", POSITION_DDL, "role-A",
        "Gibraltar AIS positions: parsed, typed, sentinels→NULL, deduplicated on msg_id, GX-validated. "
        "Pseudonymised (vessel_token), no raw MMSI.", "pseudonymous", ("event_date",), STREAMING_PROPS),
    "ais_position_dk": Table(
        "silver.ais_position_dk", POSITION_DDL + ", region STRING", "role-A",
        "Danish AIS archive positions (S5, ADR-002) — same transforms as Gibraltar, separate table so the Gibraltar "
        "KPIs can never include them.", "pseudonymous", ("event_date",)),
    "ais_static": Table(
        "silver.ais_static",
        "vessel_token STRING, imo BIGINT, ship_type INT, ship_type_group STRING, length_m DOUBLE, beam_m DOUBLE, "
        "draught_m DOUBLE, destination STRING, declared_eta STRING, static_hash STRING, valid_from TIMESTAMP, "
        "valid_to TIMESTAMP, is_current BOOLEAN, updated_ts TIMESTAMP",
        "role-A", "Vessel static data, SCD2 history (is_current = latest). Names and call signs live only in the "
        "vault (PostgreSQL vault.vessel_identity).", "pseudonymous", (), STREAMING_PROPS),
    "ais_quarantine": Table(
        "silver.ais_quarantine",
        "msg_id STRING, bronze_ref STRING, mmsi_token STRING, dq_reasons ARRAY<STRING>, msg_type STRING, "
        "source STRING, payload STRING, quarantined_ts TIMESTAMP, quarantine_date DATE",
        "role-A", "Rows rejected by the blocking quality gate, with reasons and the raw payload (Bronze retention).",
        "personal", ("quarantine_date",), STREAMING_PROPS),
    "port_calls": Table(
        "silver.port_calls",
        "call_id BIGINT, vessel_token STRING, port STRING, declared_eta TIMESTAMP, berth STRING, status STRING, "
        "agent_ref STRING, created_ts TIMESTAMP, updated_ts TIMESTAMP, source_ts_ms BIGINT",
        "role-A", "Current port calls from CDC (Debezium). Master name dropped, agent e-mail pseudonymised "
        "(agent_ref).",
        "pseudonymous", (), STREAMING_PROPS),
    "vessel_registry": Table(
        "silver.vessel_registry",
        "vessel_token STRING, imo BIGINT, flag STRING, ship_type INT, length_m DOUBLE, beam_m DOUBLE, "
        "created_ts TIMESTAMP, updated_ts TIMESTAMP, source_ts_ms BIGINT",
        "role-A", "Vessel registry from CDC. Owner/agent contact fields dropped (data minimisation).",
        "pseudonymous", (), STREAMING_PROPS),
    "erasure_requests": Table(
        "silver.erasure_requests",
        "request_id BIGINT, subject_token STRING, requested_at TIMESTAMP, status STRING, completed_at TIMESTAMP, "
        "source_ts_ms BIGINT", "role-C", "GDPR erasure requests (drive the governance DAG).", "pseudonymous", (),
        STREAMING_PROPS),
}

GOLD_DQ = {
    "dq_results": Table(
        "gold.dq_results",
        "run_ts TIMESTAMP, suite STRING, layer STRING, table_name STRING, run_kind STRING, batch_id BIGINT, "
        "checked_rows BIGINT, failed_rows BIGINT, success_pct DOUBLE, blocking_failed BOOLEAN, "
        "failed_expectations STRING, warnings_failed STRING",
        "role-A", "One row per quality-gate run (stream micro-batch or batch).", "none"),
}


GOLD = {
    # ---- speed layer (approximate, watermark-bounded)
    "traffic_minute_rt": Table(
        "gold.traffic_minute_rt",
        "minute_ts TIMESTAMP, zone_id STRING, ship_type_group STRING, msgs BIGINT, vessels_approx BIGINT, "
        "avg_sog_kn DOUBLE, max_sog_kn DOUBLE, updated_at TIMESTAMP",
        "role-B", "Speed layer: per-minute traffic (watermark 2 min, approx distinct vessels).", "none", (),
        STREAMING_PROPS),
    "traffic_hourly_rt": Table(
        "gold.traffic_hourly_rt",
        "hour_ts TIMESTAMP, zone_id STRING, ship_type_group STRING, msgs BIGINT, vessels_approx BIGINT, "
        "avg_sog_kn DOUBLE, updated_at TIMESTAMP",
        "role-B", "Speed layer: per-hour traffic (watermark 10 min, approx distinct vessels).", "none", (),
        STREAMING_PROPS),
    "vessel_last_position": Table(
        "gold.vessel_last_position",
        "vessel_token STRING, ship_type_group STRING, zone_id STRING, lat DOUBLE, lon DOUBLE, sog_kn DOUBLE, "
        "cog_deg DOUBLE, heading_deg INT, event_ts TIMESTAMP, updated_at TIMESTAMP",
        "role-B", "Latest known position per vessel (speed layer).", "pseudonymous", (), STREAMING_PROPS),
    # ---- batch layer (exact, recomputable)
    "traffic_hourly_batch": Table(
        "gold.traffic_hourly_batch",
        "hour_ts TIMESTAMP, zone_id STRING, ship_type_group STRING, msgs BIGINT, vessels BIGINT, avg_sog_kn DOUBLE, "
        "transits_eb BIGINT, transits_wb BIGINT, batch_run_id STRING, computed_at TIMESTAMP",
        "role-B", "Batch layer: exact hourly traffic and gate G1 transits by direction.", "none"),
    "transits": Table(
        "gold.transits",
        "vessel_token STRING, cross_ts TIMESTAMP, direction STRING, cross_lat DOUBLE, zone_id STRING, "
        "ship_type_group STRING", "role-B", "Gate G1 crossings (one row per crossing).", "pseudonymous"),
    "congestion_hourly": Table(
        "gold.congestion_hourly",
        "hour_ts TIMESTAMP, stopped_vessels BIGINT, baseline_p90 DOUBLE, congestion_index DOUBLE, "
        "computed_at TIMESTAMP",
        "role-B", "Stopped vessels in the Tanger Med approach vs p90 baseline of the same hour-of-week.", "none"),
    "cube_traffic": Table(
        "gold.cube_traffic",
        "day DATE, hour_of_day INT, zone_id STRING, ship_type_group STRING, flag_mid STRING, msgs BIGINT, "
        "vessels BIGINT, avg_sog_kn DOUBLE, transits BIGINT, anomalies BIGINT, gid INT, computed_at TIMESTAMP",
        "role-B", "Spark SQL cube (GROUPING SETS) over Silver positions, transits and anomalies.", "none"),
    # ---- shared
    "anomaly_events": Table(
        "gold.anomaly_events",
        "event_id STRING, type STRING, severity STRING, vessel_token STRING, event_ts TIMESTAMP, lat DOUBLE, "
        "lon DOUBLE, details STRING, status STRING, detected_ts TIMESTAMP, layer STRING",
        "role-B", "Anomaly events (AIS silence, position jump, loitering); idempotent on event_id.", "pseudonymous"),
    "batch_state": Table(
        "gold.batch_state", "layer STRING, watermark_ts TIMESTAMP, updated_at TIMESTAMP",
        "role-B", "Lambda boundary: end of the last finalised batch hour.", "none"),
    "reconciliation_audit": Table(
        "gold.reconciliation_audit",
        "run_ts TIMESTAMP, window_start TIMESTAMP, window_end TIMESTAMP, metric STRING, speed_value DOUBLE, "
        "batch_value DOUBLE, rel_diff DOUBLE, status STRING, note STRING",
        "role-B", "Speed vs batch comparison per hour and metric (OK / WARN / FAIL).", "none"),
}


GOLD_ML = {
    "eta_training_set": Table(
        "gold.eta_training_set",
        "region STRING, vessel_token STRING, trip_id STRING, event_ts TIMESTAMP, cross_ts TIMESTAMP, "
        "minutes_to_gate DOUBLE, dist_to_gate_nm DOUBLE, sog_kn DOUBLE, closing_speed_kn DOUBLE, "
        "naive_eta_min DOUBLE, lat_offset_nm DOUBLE, cog_sin DOUBLE, cog_cos DOUBLE, hour_sin DOUBLE, "
        "hour_cos DOUBLE, length_m DOUBLE, draught_m DOUBLE, ship_type_group STRING, direction STRING, split STRING",
        "role-B", "ETA-to-gate training set: features (current report + static data) and label; time-based split "
        "by crossing time.", "pseudonymous", ("region",)),
    "ml_eval": Table(
        "gold.ml_eval",
        "run_id STRING, model_version STRING, model STRING, region STRING, split STRING, metric STRING, "
        "slice STRING, value DOUBLE, eval_ts TIMESTAMP",
        "role-B", "Model evaluation by metric and slice (distance band, ship type), model vs physics baseline.",
        "none"),
    "eta_predictions": Table(
        "gold.eta_predictions",
        "vessel_token STRING, event_ts TIMESTAMP, eta_pred_min DOUBLE, naive_eta_min DOUBLE, model_version STRING, "
        "scored_at TIMESTAMP, region STRING", "role-B", "ETA predictions (batch smoke scoring; streaming in P1).",
        "pseudonymous"),
}

TOKEN_COLS = ("vessel_token", "mmsi_token")   # subject keys used by erasure (T9.3) and the access view


def columns(t: Table) -> list[str]:
    return [c.strip().split(" ")[0] for c in t.ddl.split(",")]


def token_tables() -> list[tuple[Table, str]]:
    """Every registered Delta table carrying a subject token, with its token column. Single source for the erasure
    job and the access-request view: a new table with a token cannot be forgotten."""
    out = []
    for reg in (BRONZE, SILVER, GOLD, GOLD_ML):
        for t in reg.values():
            col = next((c for c in TOKEN_COLS if c in columns(t)), None)
            if col:
                out.append((t, col))
    return out


PSEUDONYMOUS_COLS = ("vessel_token", "mmsi_token", "subject_token", "agent_ref")
RAW_IDENTITY_COLS = ("payload", "kafka_key", "mmsi", "name", "callsign", "imo")


def column_tags(t: Table) -> dict[str, str]:
    """Column classification (T9.1 tags): Pseudonymous = token (re-identifiable only with the pepper / the vault);
    PII = raw identifiers (MMSI, name, call sign inside payloads) — only in `personal` tables."""
    tags = {}
    for c in columns(t):
        if c in PSEUDONYMOUS_COLS:
            tags[c] = "Pseudonymous"
        elif t.pii_level == "personal" and c in RAW_IDENTITY_COLS:
            tags[c] = "PII"
    return tags


ALL_TABLES = {**BRONZE, **SILVER, **GOLD_DQ, **GOLD, **GOLD_ML}
