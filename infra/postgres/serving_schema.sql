-- Serving DB (pg-meta / database "serving") — tables written by Spark jobs (plan §7.5). Roles/grants in WP9.
-- Fresh install: mounted as /docker-entrypoint-initdb.d/20-serving.sql (runs after 10-init.sh created the schemas).
\connect serving

CREATE TABLE IF NOT EXISTS ops.dq_results (
    id                  BIGSERIAL PRIMARY KEY,
    run_ts              TIMESTAMP NOT NULL,
    suite               TEXT NOT NULL,
    layer               TEXT NOT NULL,
    table_name          TEXT NOT NULL,
    run_kind            TEXT NOT NULL,          -- stream | batch
    batch_id            BIGINT,
    checked_rows        BIGINT NOT NULL,
    failed_rows         BIGINT NOT NULL,
    success_pct         DOUBLE PRECISION NOT NULL,
    blocking_failed     BOOLEAN NOT NULL,
    failed_expectations TEXT,
    warnings_failed     TEXT
);
CREATE INDEX IF NOT EXISTS dq_results_run_ts_idx ON ops.dq_results (run_ts);

-- Restricted vault: the only place where vessel identity (MMSI, name, call sign) is stored next to the token.
CREATE TABLE IF NOT EXISTS vault.vessel_identity (
    vessel_token TEXT PRIMARY KEY,
    mmsi         BIGINT NOT NULL,
    imo          BIGINT,
    name         TEXT,
    callsign     TEXT,
    first_seen   TIMESTAMP NOT NULL,
    last_seen    TIMESTAMP NOT NULL
);

-- WP5 — speed-layer serving tables for Grafana (rt) and reconciliation for ops
CREATE TABLE IF NOT EXISTS rt.kpi_minute (
    minute_ts TIMESTAMP NOT NULL, zone_id TEXT NOT NULL, ship_type_group TEXT NOT NULL,
    msgs BIGINT, vessels_approx BIGINT, avg_sog_kn DOUBLE PRECISION, max_sog_kn DOUBLE PRECISION,
    updated_at TIMESTAMP, PRIMARY KEY (minute_ts, zone_id, ship_type_group));
CREATE TABLE IF NOT EXISTS rt.vessel_last_position (
    vessel_token TEXT PRIMARY KEY, ship_type_group TEXT, zone_id TEXT, lat DOUBLE PRECISION, lon DOUBLE PRECISION,
    sog_kn DOUBLE PRECISION, cog_deg DOUBLE PRECISION, heading_deg INT, event_ts TIMESTAMP, updated_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS rt.anomaly_feed (
    event_id TEXT PRIMARY KEY, type TEXT, severity TEXT, vessel_token TEXT, event_ts TIMESTAMP,
    lat DOUBLE PRECISION, lon DOUBLE PRECISION, details TEXT, status TEXT, detected_ts TIMESTAMP, layer TEXT);
CREATE TABLE IF NOT EXISTS ops.reconciliation (
    run_ts TIMESTAMP, window_start TIMESTAMP, window_end TIMESTAMP, metric TEXT, speed_value DOUBLE PRECISION,
    batch_value DOUBLE PRECISION, rel_diff DOUBLE PRECISION, status TEXT, note TEXT,
    PRIMARY KEY (window_start, metric, run_ts));

-- WP7 — streaming heartbeat (T7.5) and pipeline alerts (DAG failure callbacks; Grafana in WP8)
CREATE TABLE IF NOT EXISTS ops.pipeline_heartbeat (
    query TEXT PRIMARY KEY, batch_id BIGINT, rows BIGINT, updated_at TIMESTAMP NOT NULL);
CREATE TABLE IF NOT EXISTS ops.alerts (
    id BIGSERIAL PRIMARY KEY, created_at TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'utc'),
    source TEXT NOT NULL, severity TEXT NOT NULL, message TEXT NOT NULL, details TEXT);

-- WP9 — GDPR evidence (T9.3): one row per erasure request × table (before/after counts, files physically removed)
CREATE TABLE IF NOT EXISTS ops.erasure_audit (
    request_id BIGINT NOT NULL, table_name TEXT NOT NULL, rows_before BIGINT, rows_after BIGINT,
    files_removed TEXT, executed_at TIMESTAMP NOT NULL, PRIMARY KEY (request_id, table_name));
-- right of access (Art. 15): MMSI → token, then gold.v_subject_access in Spark SQL lists the subject's data
CREATE OR REPLACE FUNCTION vault.subject_token(p_mmsi BIGINT) RETURNS TEXT
    LANGUAGE sql STABLE AS $$ SELECT vessel_token FROM vault.vessel_identity WHERE mmsi = p_mmsi $$;

-- Opposition list (Art. 17 + 21): tokens of erased subjects. Ingestion (Bronze stream, recordings, DMA) and Silver
-- drop every message carrying one of these tokens, so a vessel that keeps transmitting is not re-ingested.
-- Only the pseudonymous token is kept (no MMSI, no name): minimum needed to honour the objection. Lifted by the DPO.
CREATE TABLE IF NOT EXISTS vault.subject_optout (
    subject_token TEXT PRIMARY KEY, request_id BIGINT, created_at TIMESTAMP NOT NULL DEFAULT (now() AT TIME ZONE 'utc'));
