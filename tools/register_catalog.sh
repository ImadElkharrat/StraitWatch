#!/bin/bash
# T8.1 — register the lakehouse Delta tables + the Lambda view in the Spark Thrift Server catalogue (idempotent).
# Runs INSIDE the spark-thrift container:  docker exec spark-thrift bash /opt/app/sql/../tools… → use:
#   MSYS_NO_PATHCONV=1 docker exec -i spark-thrift bash -s < tools/register_catalog.sh
# A table whose Delta log does not exist yet (job not run on this machine) is skipped and reported, not failed.
set -uo pipefail
URL='jdbc:hive2://localhost:10000/default'
# authenticated as data_engineer (CUSTOM auth); -w reads the password from the secret file (never on the command line)
AUTH=(-n data_engineer -w /run/secrets/user_data_engineer_password)
OUT=/tmp/catalog.sql
: > "$OUT"
skipped=0; kept=0
for f in /opt/app/sql/ddl/[0-9]*.sql; do
  while IFS= read -r line; do
    if [[ "$line" =~ LOCATION\ \'([^\']+)\' ]]; then
      if [ -d "${BASH_REMATCH[1]}/_delta_log" ]; then echo "$line" >> "$OUT"; kept=$((kept+1));
      else echo "skip (no Delta log yet): ${BASH_REMATCH[1]}"; skipped=$((skipped+1)); fi
    else
      echo "$line" >> "$OUT"
    fi
  done < "$f"
done
echo "tables registered: $kept, skipped: $skipped"
/opt/spark/bin/beeline -u "$URL" "${AUTH[@]}" --silent=true --showHeader=false -f "$OUT" 2>&1 | grep -viE "^$|^\+|warn|SLF4J" | tail -5
/opt/spark/bin/beeline -u "$URL" "${AUTH[@]}" --silent=true --outputformat=csv2 \
  -e "SHOW TABLES IN bronze; SHOW TABLES IN silver; SHOW TABLES IN gold;" 2>/dev/null | grep -v '^namespace' | grep -c . \
  | sed 's/^/catalogue objects: /'
