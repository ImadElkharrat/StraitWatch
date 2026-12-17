"""Summarise Debezium events read from stdin (kafka-console-consumer with print.key=true, key.separator='|')."""
import collections
import json
import sys

topic = sys.argv[1] if len(sys.argv) > 1 else "?"
ops, tomb, pii = collections.Counter(), 0, None
for line in sys.stdin:
    _key, _, val = line.rstrip("\n").partition("|")
    if val == "null":
        tomb += 1
        continue
    e = json.loads(val)
    ops[e["op"]] += 1
    if e["op"] == "c" and e.get("after") and pii is None:
        pii = {k: v for k, v in e["after"].items() if "email" in k or k.endswith("_name") or k == "master_name"}
print(f"{topic:17s} r={ops['r']:3d} c={ops['c']:3d} u={ops['u']:3d} d={ops['d']:3d} tombstones={tomb}")
if pii:
    print("   exemple PII (Faker):", pii)
