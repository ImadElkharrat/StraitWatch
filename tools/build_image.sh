#!/bin/bash
# Build an image with retries (unstable network on the dev machine). Usage: tools/build_image.sh <dockerfile> <tag> [log]
set -uo pipefail
cd "$(dirname "$0")/.."
DOCKERFILE=$1
TAG=$2
LOG=${3:-/tmp/build.log}
for attempt in 1 2 3; do
  if timeout 3500 docker build --progress=plain -f "$DOCKERFILE" -t "$TAG" . > "$LOG" 2>&1; then
    echo "BUILD OK $TAG (attempt $attempt)"
    exit 0
  fi
  echo "attempt $attempt failed: $(grep -m1 -E 'ERROR' "$LOG" | cut -c1-200)"
  sleep 20
done
echo "BUILD FAILED $TAG"
exit 1
