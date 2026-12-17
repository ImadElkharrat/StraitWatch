#!/bin/bash
# pg-ops: logical replication user for Debezium (password from Docker secret). Tables come in T2.3.
set -euo pipefail
DBZ_PW=$(cat /run/secrets/debezium_password)
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<SQL
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD '${DBZ_PW}';
GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium;
SQL
