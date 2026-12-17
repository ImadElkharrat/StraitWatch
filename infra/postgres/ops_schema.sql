-- T2.3 — Port-ops OLTP schema (CDC source S2). Applied at first start (docker-entrypoint-initdb.d/20-schema.sql)
-- or on an existing volume with: docker exec -i pg-ops psql -U ops -d portops < infra/postgres/ops_schema.sql
-- PII (Faker-generated): owner_*, agent_*, master_name → dropped or pseudonymised in Silver (T4.5).

CREATE TABLE IF NOT EXISTS vessel_registry (
    mmsi          BIGINT PRIMARY KEY,
    imo           BIGINT,
    name          TEXT,
    callsign      TEXT,
    flag          TEXT,                 -- MID-derived country code
    ship_type     INTEGER,              -- AIS ship type code
    length_m      NUMERIC(6,1),
    beam_m        NUMERIC(5,1),
    owner_name    TEXT,                 -- PII
    owner_email   TEXT,                 -- PII
    owner_phone   TEXT,                 -- PII
    agent_name    TEXT,                 -- PII
    agent_email   TEXT,                 -- PII
    agent_phone   TEXT,                 -- PII
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS port_calls (
    call_id       BIGSERIAL PRIMARY KEY,
    mmsi          BIGINT NOT NULL REFERENCES vessel_registry(mmsi) ON DELETE CASCADE,
    port          TEXT NOT NULL DEFAULT 'MAPTM',   -- UN/LOCODE Tanger Med
    declared_eta  TIMESTAMPTZ NOT NULL,
    berth         TEXT,
    status        TEXT NOT NULL DEFAULT 'EXPECTED'
                  CHECK (status IN ('EXPECTED', 'ARRIVED', 'BERTHED', 'DEPARTED')),
    master_name   TEXT,                 -- PII
    agent_email   TEXT,                 -- PII
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS port_calls_mmsi_idx ON port_calls (mmsi);
CREATE INDEX IF NOT EXISTS port_calls_status_idx ON port_calls (status);

CREATE TABLE IF NOT EXISTS erasure_requests (
    request_id    BIGSERIAL PRIMARY KEY,
    subject_mmsi  BIGINT NOT NULL,
    requested_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    status        TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'IN_PROGRESS', 'DONE', 'REJECTED')),
    completed_at  TIMESTAMPTZ,
    note          TEXT
);

-- full "before" image on UPDATE/DELETE events (Debezium envelope)
ALTER TABLE vessel_registry  REPLICA IDENTITY FULL;
ALTER TABLE port_calls       REPLICA IDENTITY FULL;
ALTER TABLE erasure_requests REPLICA IDENTITY FULL;

-- publication owned by the table owner; the Debezium connector uses it (publication.autocreate.mode=disabled)
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
    CREATE PUBLICATION dbz_publication FOR TABLE vessel_registry, port_calls, erasure_requests;
  END IF;
END $$;

GRANT SELECT ON vessel_registry, port_calls, erasure_requests TO debezium;
