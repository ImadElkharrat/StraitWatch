#!/bin/bash
# Wait for an existing DAG run to finish (robust to slow docker exec), then print every task and the jobs' result lines.
# Usage: tools/airflow_wait.sh <dag_id> <run_id> [timeout_s] [result keys...]
set -uo pipefail
export MSYS_NO_PATHCONV=1
DAG=$1
RID=$2
TIMEOUT=${3:-3000}
shift 3 || true
KEYS=("$@")
state_of() {
  timeout 90 docker exec airflow airflow dags list-runs "$DAG" -o json 2>/dev/null | grep '^\[' | tail -1 |
    python -c "import sys,json
try:
    print(next((r['state'] for r in json.load(sys.stdin) if r['run_id']=='$RID'), ''))
except Exception:
    print('')"
}
end=$((SECONDS + TIMEOUT))
state=""
while [ $SECONDS -lt $end ]; do
  state=$(state_of)
  case "$state" in success|failed) break ;; esac
  sleep 20
done
echo "RUN $RID: ${state:-timeout}"
timeout 90 docker exec airflow airflow tasks states-for-dag-run "$DAG" "$RID" -o json 2>/dev/null | grep '^\[' | tail -1 |
  python -c "import sys,json
for t in json.load(sys.stdin):
    print(f\"  {t['task_id']:40s} {str(t['state']):16s} {str(t.get('start_date') or '')[11:19]} -> {str(t.get('end_date') or '')[11:19]}\")"
STAMP=$(echo "$RID" | sed -E 's/.*T([0-9:]+)\..*/\1/')
for k in "${KEYS[@]}"; do
  timeout 90 docker exec airflow bash -c "grep -ho '$k {.*' \$(ls -t \$(find /opt/airflow/logs -path '*$STAMP*' -name '*.log')) 2>/dev/null | head -1 | cut -c1-500"
done
