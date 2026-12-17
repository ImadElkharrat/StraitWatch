#!/bin/bash
# T2.4 — (re)register the Debezium connector. The password is injected from the Docker secret file, never committed.
set -euo pipefail
cd "$(dirname "$0")/../.."
CONNECT=${CONNECT_URL:-http://localhost:8083}
PW=$(cat secrets/debezium_password)
CFG=$(sed "s|__DEBEZIUM_PASSWORD__|${PW}|" infra/connect/portops-cdc.json | python -c "import sys,json;print(json.dumps(json.load(sys.stdin)['config']))")
# PUT /connectors/<name>/config is idempotent: creates or updates
curl -fsS -X PUT -H "Content-Type: application/json" --data "$CFG" "$CONNECT/connectors/portops-cdc/config" > /dev/null
sleep 5
curl -fsS "$CONNECT/connectors/portops-cdc/status"; echo
