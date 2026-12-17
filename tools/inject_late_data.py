"""T2.6 — dirty-data injector for tests, failure drills and the demo (plan §5.4 step 6, §12.4 drills 4–7).

Takes real AIS messages (a recording / sample NDJSON.gz) and publishes them to Kafka `ais.raw` with defects:
  --late-pct        event time shifted 10–45 min into the past  → speed layer undercounts, batch corrects (Lambda demo)
  --dup-pct         message sent twice                           → dedupe on msg_id in Silver
  --ooo-pct         message swapped with a later one             → out-of-order arrival
  --bad-coords-pct  latitude/longitude out of range              → GX blocking failure, quarantine
  --malformed-pct   non-JSON payload                             → DLQ / parse_ok = false
Every injected message carries Kafka header source=injector and defect=<type>, so tests can count them.

Usage:
  python tools/inject_late_data.py --input "data/sample/*.ndjson.gz" --n 500 --late-pct 8 --dry-run
  python tools/inject_late_data.py --bootstrap localhost:29092 --n 2000 --bad-coords-pct 5
The core (`plan_injection`) is pure and deterministic for a given --seed: unit-tested in tests/unit/test_injector.py.
"""
from __future__ import annotations

import argparse
import copy
import glob
import gzip
import json
import random
import re
import zlib
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})(\.\d+)?(.*)$")
POSITION_TYPES = {"PositionReport", "StandardClassBPositionReport", "ExtendedClassBPositionReport"}


@dataclass
class Out:
    key: str | None
    value: str
    defect: str = "none"


@dataclass
class Plan:
    messages: list[Out] = field(default_factory=list)
    counts: Counter = field(default_factory=Counter)


def read_messages(pattern: str, n: int) -> list[dict]:
    out: list[dict] = []
    for f in sorted(glob.glob(pattern, recursive=True)):
        try:
            with gzip.open(f, "rt", encoding="utf-8") as fh:
                for line in fh:
                    try:
                        m = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if m.get("MessageType") in POSITION_TYPES:
                        out.append(m)
                        if len(out) >= n:
                            return out
        except (EOFError, OSError, zlib.error):  # open hour file / corrupted block
            continue
    return out


def shift_time_utc(s: str, minutes: float) -> str:
    """'2026-11-18 10:00:00.123 +0000 UTC' shifted by -minutes; keeps the aisstream format."""
    m = TS_RE.match(s or "")
    if not m:
        return s
    t = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S") - timedelta(minutes=minutes)
    return t.strftime("%Y-%m-%d %H:%M:%S") + (m.group(2) or "") + m.group(3)


def _ts(msg: dict) -> datetime | None:
    m = TS_RE.match(msg.get("MetaData", {}).get("time_utc") or "")
    return datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc) if m else None


def refresh_time(msg: dict, shift: timedelta) -> dict:
    """Move a recorded message forward by a common `shift`, so the newest one lands at 'now' and the relative spacing
    is kept (giving every message the same time would make moored vessels' reports identical → msg_id collisions)."""
    msg = copy.deepcopy(msg)
    t = _ts(msg)
    if t is not None:
        msg["MetaData"]["time_utc"] = (t + shift).strftime("%Y-%m-%d %H:%M:%S.%f") + " +0000 UTC"
    return msg


def _body(msg: dict) -> dict:
    return msg.get("Message", {}).get(msg.get("MessageType"), {})


def plan_injection(msgs: Iterable[dict], *, late_pct=0.0, dup_pct=0.0, ooo_pct=0.0, bad_coords_pct=0.0,
                   malformed_pct=0.0, seed=7, now: datetime | None = None, refresh=True) -> Plan:
    """Turn clean messages into an ordered list of payloads with the requested share of each defect.
    Percentages are of the input count; one message gets at most one defect."""
    rng = random.Random(seed)
    now = now or datetime.now(timezone.utc)
    msgs = list(msgs)
    newest = max((x for x in map(_ts, msgs) if x), default=now)
    base = [refresh_time(m, now - newest) if refresh else copy.deepcopy(m) for m in msgs]
    n = len(base)
    idx = list(range(n))
    rng.shuffle(idx)
    quotas = [("late", late_pct), ("duplicate", dup_pct), ("out_of_order", ooo_pct),
              ("bad_coords", bad_coords_pct), ("malformed", malformed_pct)]
    defect_of: dict[int, str] = {}
    pos = 0
    for name, pct in quotas:
        k = round(n * pct / 100)
        for i in idx[pos:pos + k]:
            defect_of[i] = name
        pos += k
    if pos > n:
        raise ValueError("sum of percentages > 100")

    plan = Plan()
    held: list[Out] = []  # out-of-order messages released a few positions later
    for i, m in enumerate(base):
        key = str(m.get("MetaData", {}).get("MMSI", "")) or None
        d = defect_of.get(i, "none")
        if d == "late":
            mins = rng.uniform(10, 45)
            m["MetaData"]["time_utc"] = shift_time_utc(m["MetaData"]["time_utc"], mins)
        elif d == "bad_coords":
            bad_lat, bad_lon = rng.choice([(95.5, -5.5), (35.9, -200.0), (-123.4, 400.0)])
            m["MetaData"]["latitude"], m["MetaData"]["longitude"] = bad_lat, bad_lon
            b = _body(m)
            if "Latitude" in b:
                b["Latitude"], b["Longitude"] = bad_lat, bad_lon
        out = Out(key, "{not json: " + json.dumps(m)[:40] if d == "malformed" else json.dumps(m), d)
        if d == "out_of_order":
            held.append(out)
            plan.counts[d] += 1
            continue
        plan.messages.append(out)
        plan.counts[d] += 1
        if d == "duplicate":
            plan.messages.append(Out(key, out.value, "duplicate_copy"))
            plan.counts["duplicate_copy"] += 1
        if held and rng.random() < 0.5:  # release held messages after a later one → order inverted
            plan.messages.append(held.pop(0))
    plan.messages.extend(held)
    return plan


def publish(messages: Iterator[Out] | list[Out], bootstrap: str, topic: str, rate: float) -> int:
    import time
    from pathlib import Path

    from confluent_kafka import Producer

    secret = Path(__file__).resolve().parents[1] / "secrets" / "kafka_tools_password"
    # SASL principal `tools`: WRITE on ais.raw only (hardening, infra/kafka/create_topics.sh)
    p = Producer({"bootstrap.servers": bootstrap, "linger.ms": 20, "compression.type": "lz4",
                  "security.protocol": "SASL_PLAINTEXT", "sasl.mechanism": "PLAIN", "sasl.username": "tools",
                  "sasl.password": secret.read_text(encoding="utf-8").strip()})
    sent = 0
    for o in messages:
        p.produce(topic, key=o.key, value=o.value,
                  headers=[("source", b"injector"), ("defect", o.defect.encode())])
        sent += 1
        if rate:
            time.sleep(1.0 / rate)
        p.poll(0)
    p.flush(30)
    return sent


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", default="data/sample/*.ndjson.gz")
    ap.add_argument("--n", type=int, default=1000, help="clean messages to start from")
    for d in ("late", "dup", "ooo", "bad-coords", "malformed"):
        ap.add_argument(f"--{d}-pct", type=float, default=0.0)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--no-refresh", action="store_true", help="keep the recorded event times")
    ap.add_argument("--bootstrap", default="localhost:29092")
    ap.add_argument("--topic", default="ais.raw")
    ap.add_argument("--rate", type=float, default=0, help="messages/s (0 = as fast as possible)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args()
    msgs = read_messages(a.input, a.n)
    plan = plan_injection(msgs, late_pct=a.late_pct, dup_pct=a.dup_pct, ooo_pct=a.ooo_pct,
                          bad_coords_pct=a.bad_coords_pct, malformed_pct=a.malformed_pct, seed=a.seed,
                          refresh=not a.no_refresh)
    summary = {"input": len(msgs), "output": len(plan.messages), "defects": dict(plan.counts)}
    if not a.dry_run:
        summary["sent"] = publish(plan.messages, a.bootstrap, a.topic, a.rate)
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
