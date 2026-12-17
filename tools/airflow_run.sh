#!/bin/bash
# Trigger an Airflow DAG run and wait for it; prints the state of every task at the end.
# Usage: tools/airflow_run.sh <dag_id> '<conf json>' [logical_date ISO] [timeout_s]
set -euo pipefail
export MSYS_NO_PATHCONV=1
DAG=$1
CONF=${2:-'{}'}
LOGICAL=${3:-}
TIMEOUT=${4:-3000}
docker exec airflow airflow dags unpause "$DAG" > /dev/null 2>&1
ARGS=(airflow dags trigger "$DAG" --conf "$CONF" -o json)
[ -n "$LOGICAL" ] && ARGS+=(--logical-date "$LOGICAL")
# the CLI prints log lines before the JSON → keep only the JSON line
TRIGGER_OUTPUT=$(docker exec airflow "${ARGS[@]}")
RID=$(printf '%s\n' "$TRIGGER_OUTPUT" | grep '^\[' | tail -1 |
      python -c "import sys,json; print(json.load(sys.stdin)[0]['dag_run_id'])")
echo "run: $RID"
# NB: a paused DAG does not execute its runs → stay unpaused while waiting, pause again at the end (dev machine:
# avoids piling up scheduled runs)
end=$((SECONDS + TIMEOUT))
state=""
while [ $SECONDS -lt $end ]; do
  state=$(docker exec airflow airflow dags list-runs "$DAG" -o json 2>/dev/null |
          grep '^\[' | tail -1 |
          python -c "import sys,json; print(next((r['state'] for r in json.load(sys.stdin) if r['run_id']=='$RID'), ''))") || state=""
  case "$state" in success|failed) break ;; esac
  sleep 15
done
docker exec airflow airflow dags pause "$DAG" > /dev/null 2>&1
echo "DAG $DAG run state: ${state:-timeout}"
docker exec airflow airflow tasks states-for-dag-run "$DAG" "$RID" -o json 2>/dev/null |
  grep '^\[' | tail -1 |
  python -c "import sys,json
tasks = json.load(sys.stdin)
if not tasks:
    sys.exit('No tasks were created for this DAG run')
for task in tasks:
    print(f\"  {task['task_id']:45s} {task['state']}\")"
[[ "$state" == "success" ]]
