"""T9.3 evidence — files physically gone after VACUUM, checked from the Delta log (independent of the erasure job).

For each table and each DELETE commit since --since (ISO UTC), the `remove` actions list the data files that held the
deleted rows; after `VACUUM RETAIN 0 HOURS` none of them may still exist on disk.
Runs inside the Spark image (lakehouse volume mounted):  tools/oneshot.sh job ../../tools/erasure_files_check.py
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, "/opt/app/src")
from straitwatch.common.tables import BRONZE, token_tables  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", required=True, help="ISO UTC, e.g. 2026-11-21T12:00:00")
    a = ap.parse_args()
    since_ms = int(datetime.fromisoformat(a.since).replace(tzinfo=timezone.utc).timestamp() * 1000)
    paths = [t.path for t, _ in token_tables()] + [BRONZE[k].path for k in ("portops_cdc_vessel_registry",
                                                                             "portops_cdc_port_calls")]
    report, ok = {}, True
    for p in paths:
        log = Path(p) / "_delta_log"
        if not log.is_dir():
            continue
        removed, deletes = [], 0
        for f in sorted(log.glob("*.json")):
            actions = [json.loads(line) for line in f.read_text(encoding="utf-8").splitlines() if line.strip()]
            info = next((x["commitInfo"] for x in actions if "commitInfo" in x), {})
            if info.get("operation") != "DELETE" or info.get("timestamp", 0) < since_ms:
                continue
            deletes += 1
            removed += [x["remove"]["path"] for x in actions if "remove" in x]
        if deletes:
            still = [r for r in removed if os.path.exists(os.path.join(p, r))]
            ok &= not still
            report[p.removeprefix("/lakehouse/")] = {"delete_commits": deletes, "files_removed_by_delete":
                                                     len(removed), "still_on_disk": len(still)}
    print("ERASURE_FILES", json.dumps({"ok": ok, "since": a.since, "tables": report}))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
