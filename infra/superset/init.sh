#!/usr/bin/env bash
# T8.2 — idempotent Superset bootstrap, then the web server.
#   1. metadata DB migrations   2. admin user (password from Docker secret)   3. roles/permissions
#   4. import the versioned assets (database connection, datasets, charts, 4 dashboards) if present
set -euo pipefail
superset db upgrade
superset fab create-admin --username admin --firstname StraitWatch --lastname Admin \
  --email admin@straitwatch.local --password "$(cat /run/secrets/superset_admin_password)" || true
superset init
ASSETS=/app/straitwatch-assets/straitwatch_dashboards.zip
if [ -f "$ASSETS" ]; then
  superset import-dashboards -p "$ASSETS" -u admin && echo "[straitwatch] assets imported"
  # exported assets never contain passwords: set the Thrift service-account password from its Docker secret
  superset set-database-uri -d "StraitWatch Lakehouse" \
    -u "hive://svc_superset:$(cat /run/secrets/thrift_superset_password)@spark-thrift:10000/default" > /dev/null \
    && echo "[straitwatch] lakehouse connection: password set from secret"
fi
exec /usr/bin/run-server.sh
