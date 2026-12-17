-- Service accounts on the serving DB (plan §8 access matrix; completed in WP9 T9.2).
-- Applied with: psql -v grafana_pw="..." -v superset_pw="..." -f roles.sql  (passwords come from ./secrets, never committed)
-- Superset metadata DB (dashboards, charts, users) — owned by its own service account (T8.2)
\connect postgres
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'svc_superset') THEN
    CREATE ROLE svc_superset LOGIN;
  END IF;
END $$;
ALTER ROLE svc_superset PASSWORD :'superset_pw';
SELECT 'CREATE DATABASE superset OWNER svc_superset'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'superset')\gexec
REVOKE CONNECT ON DATABASE serving FROM PUBLIC;   -- Superset reads the lakehouse via Thrift, not the serving DB

\connect serving
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'svc_grafana_ro') THEN
    CREATE ROLE svc_grafana_ro LOGIN;
  END IF;
END $$;
ALTER ROLE svc_grafana_ro PASSWORD :'grafana_pw';
GRANT CONNECT ON DATABASE serving TO svc_grafana_ro;
GRANT USAGE ON SCHEMA rt, ops TO svc_grafana_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA rt, ops TO svc_grafana_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA rt GRANT SELECT ON TABLES TO svc_grafana_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA ops GRANT SELECT ON TABLES TO svc_grafana_ro;
REVOKE ALL ON SCHEMA vault FROM svc_grafana_ro;   -- the identity vault is never visible to dashboards

-- ---------------------------------------------------------------- WP9 T9.2 — human roles (access matrix)
-- viewer: no database access at all (dashboards only). Group roles carry the privileges; one demo login each.
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'analyst') THEN CREATE ROLE analyst LOGIN; END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'data_engineer') THEN CREATE ROLE data_engineer LOGIN; END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dpo_auditor') THEN CREATE ROLE dpo_auditor LOGIN; END IF;
END $$;
ALTER ROLE analyst PASSWORD :'analyst_pw';
ALTER ROLE data_engineer PASSWORD :'data_engineer_pw';
ALTER ROLE dpo_auditor PASSWORD :'dpo_auditor_pw';
GRANT CONNECT ON DATABASE serving TO analyst, data_engineer, dpo_auditor;
REVOKE ALL ON SCHEMA vault FROM PUBLIC;
REVOKE ALL ON FUNCTION vault.subject_token(BIGINT) FROM PUBLIC;
-- analyst: speed-layer aggregates and pseudonymous positions only
GRANT USAGE ON SCHEMA rt TO analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA rt TO analyst;
-- data_engineer: everything except the vault
GRANT USAGE ON SCHEMA rt, ops TO data_engineer;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA rt, ops TO data_engineer;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA ops TO data_engineer;
-- dpo_auditor: read-only on audit tables + READ on the vault (identity resolution for access / erasure requests)
GRANT USAGE ON SCHEMA ops, vault TO dpo_auditor;
GRANT SELECT ON ops.erasure_audit, ops.dq_results, ops.reconciliation, ops.alerts TO dpo_auditor;
GRANT SELECT ON vault.vessel_identity TO dpo_auditor;
GRANT SELECT ON vault.subject_optout TO dpo_auditor;   -- opposition list (tokens only)
GRANT EXECUTE ON FUNCTION vault.subject_token(BIGINT) TO dpo_auditor;
