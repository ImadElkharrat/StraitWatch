"""T2.3 — Port-ops OLTP simulator (CDC source S2, plan §4.6).

Seeds `vessel_registry` from real vessels seen in AIS ShipStaticData (recordings), adds Faker contact data (the PII),
then mutates `port_calls` so Debezium sees real c/u/d events:
  insert call (EXPECTED) · ETA correction · status EXPECTED→ARRIVED→BERTHED→DEPARTED · cancellation (delete)
  · agent change on the registry · new vessel registered · vessel deregistered (delete, cascades to its calls).
`erasure_requests` rows are only created on demand (--erase MMSI) to drive the GDPR demo.

Usage:
  python simulators/portops_sim.py --seed-only
  python simulators/portops_sim.py --rate 30 --duration-min 5          # 30 events/min for 5 minutes
  python simulators/portops_sim.py --erase 311022500
Deterministic: same --seed and same AIS input → same sequence of operations.
"""
from __future__ import annotations

import argparse
import glob
import gzip
import json
import logging
import os
import random
import re
import time
import zlib
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(os.environ.get("STRAITWATCH_ROOT", Path(__file__).resolve().parents[1]))
TANGER_MED_RE = re.compile(r"MAPTM|MA PTM|TANGER|TNG|TGM|PTM", re.I)
BERTHS = [f"TC{i}" for i in range(1, 5)] + [f"MED{i}" for i in range(1, 9)] + ["PASSENGER-1", "PASSENGER-2", "RORO-1"]
NEXT_STATUS = {"EXPECTED": "ARRIVED", "ARRIVED": "BERTHED", "BERTHED": "DEPARTED"}
OPS = [  # (operation, weight)
    ("insert_call", 30), ("eta_update", 25), ("advance_status", 25), ("cancel_call", 7),
    ("agent_change", 9), ("register_vessel", 3), ("deregister_vessel", 1),
]
log = logging.getLogger("portops_sim")


# ------------------------------------------------------------------ AIS static data
def load_static_vessels(pattern: str) -> list[dict]:
    """Latest ShipStaticData per MMSI from NDJSON.gz files; tolerates the file still being written."""
    vessels: dict[int, dict] = {}
    for f in sorted(glob.glob(pattern, recursive=True)):
        try:
            with gzip.open(f, "rt", encoding="utf-8") as fh:
                for line in fh:
                    try:
                        m = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if m.get("MessageType") != "ShipStaticData":
                        continue
                    s = m["Message"]["ShipStaticData"]
                    mmsi = s.get("UserID")
                    if not mmsi or not re.fullmatch(r"[2-7]\d{8}", str(mmsi)):
                        continue
                    d = s.get("Dimension") or {}
                    vessels[mmsi] = {
                        "mmsi": mmsi,
                        "imo": s.get("ImoNumber") or None,
                        "name": (s.get("Name") or "").strip() or None,
                        "callsign": (s.get("CallSign") or "").strip() or None,
                        "ship_type": s.get("Type"),
                        "length_m": (d.get("A", 0) + d.get("B", 0)) or None,
                        "beam_m": (d.get("C", 0) + d.get("D", 0)) or None,
                        "destination": (s.get("Destination") or "").strip(),
                    }
        except (EOFError, OSError, zlib.error):  # open hour file / corrupted block
            continue
    return sorted(vessels.values(), key=lambda v: v["mmsi"])


def synthetic_vessels(rng: random.Random, n: int = 40) -> list[dict]:
    """Fallback when no recordings are available (fresh clone): synthetic but valid MMSIs."""
    mids = [224, 225, 242, 255, 311, 352, 538, 636, 209, 249]
    out = []
    for i in range(n):
        mmsi = rng.choice(mids) * 1_000_000 + rng.randrange(1, 999_999)
        out.append({"mmsi": mmsi, "imo": 9_000_000 + i, "name": f"SIM VESSEL {i:02d}", "callsign": f"SIM{i:02d}",
                    "ship_type": rng.choice([60, 69, 70, 71, 79, 80, 89]), "length_m": rng.randint(30, 330),
                    "beam_m": rng.randint(8, 48), "destination": rng.choice(["MAPTM", "ESALG", "GIGIB", "TANGER MED"])})
    return out


# ------------------------------------------------------------------ simulator
class Simulator:
    def __init__(self, conn, vessels: list[dict], seed: int, locales=("fr_FR", "es_ES", "en_GB", "ar_AA")):
        from faker import Faker

        self.conn = conn
        self.rng = random.Random(seed)
        self.fake = Faker(list(locales))
        self.fake.seed_instance(seed)
        self.all_vessels = vessels
        self.counts: dict[str, int] = {}

    # --- helpers
    def _q(self, sql: str, args=()):
        with self.conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall() if cur.description else None

    def _contact(self) -> dict:
        f = self.fake
        return {"owner_name": f.company(), "owner_email": f.company_email(), "owner_phone": f.phone_number(),
                "agent_name": f.name(), "agent_email": f.email(), "agent_phone": f.phone_number()}

    def _bump(self, op: str) -> None:
        self.counts[op] = self.counts.get(op, 0) + 1

    def _insert_vessel(self, v: dict) -> None:
        c = self._contact()
        self._q("""INSERT INTO vessel_registry (mmsi, imo, name, callsign, flag, ship_type, length_m, beam_m,
                       owner_name, owner_email, owner_phone, agent_name, agent_email, agent_phone)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (mmsi) DO NOTHING""",
                (v["mmsi"], v["imo"], v["name"], v["callsign"], str(v["mmsi"])[:3], v["ship_type"], v["length_m"],
                 v["beam_m"], c["owner_name"], c["owner_email"], c["owner_phone"], c["agent_name"], c["agent_email"],
                 c["agent_phone"]))

    # --- seeding
    def seed(self, n_registered: int) -> int:
        """Register the Tanger Med-bound vessels first, then others up to n_registered."""
        tm = [v for v in self.all_vessels if TANGER_MED_RE.search(v["destination"] or "")]
        others = [v for v in self.all_vessels if v not in tm]
        self.rng.shuffle(others)
        chosen = (tm + others)[:max(n_registered, len(tm))]
        for v in chosen:
            self._insert_vessel(v)
        self.conn.commit()
        log.info("seed: %d vessels registered (%d bound to Tanger Med)", len(chosen), len(tm))
        return len(chosen)

    # --- operations
    def insert_call(self) -> bool:
        rows = self._q("""SELECT r.mmsi FROM vessel_registry r
                          WHERE NOT EXISTS (SELECT 1 FROM port_calls c WHERE c.mmsi = r.mmsi AND c.status <> 'DEPARTED')
                          ORDER BY r.mmsi""")
        if not rows:
            return False
        mmsi = self.rng.choice(rows)[0]
        eta = datetime.now(timezone.utc) + timedelta(minutes=self.rng.randint(60, 48 * 60))
        self._q("""INSERT INTO port_calls (mmsi, declared_eta, berth, master_name, agent_email)
                   VALUES (%s, %s, %s, %s, %s)""",
                (mmsi, eta, self.rng.choice(BERTHS), self.fake.name(), self.fake.email()))
        return True

    def eta_update(self) -> bool:
        rows = self._q("SELECT call_id FROM port_calls WHERE status = 'EXPECTED' ORDER BY call_id")
        if not rows:
            return False
        cid = self.rng.choice(rows)[0]
        delta = self.rng.choice([-1, 1]) * self.rng.randint(10, 180)
        self._q("""UPDATE port_calls SET declared_eta = declared_eta + make_interval(mins => %s), updated_at = now()
                   WHERE call_id = %s""", (delta, cid))
        return True

    def advance_status(self) -> bool:
        rows = self._q("SELECT call_id, status FROM port_calls WHERE status <> 'DEPARTED' ORDER BY call_id")
        if not rows:
            return False
        cid, status = self.rng.choice(rows)
        self._q("UPDATE port_calls SET status = %s, updated_at = now() WHERE call_id = %s", (NEXT_STATUS[status], cid))
        return True

    def cancel_call(self) -> bool:
        rows = self._q("SELECT call_id FROM port_calls WHERE status = 'EXPECTED' ORDER BY call_id")
        if not rows:
            return False
        self._q("DELETE FROM port_calls WHERE call_id = %s", (self.rng.choice(rows)[0],))
        return True

    def agent_change(self) -> bool:
        rows = self._q("SELECT mmsi FROM vessel_registry ORDER BY mmsi")
        if not rows:
            return False
        c = self._contact()
        self._q("""UPDATE vessel_registry SET agent_name = %s, agent_email = %s, agent_phone = %s, updated_at = now()
                   WHERE mmsi = %s""", (c["agent_name"], c["agent_email"], c["agent_phone"], self.rng.choice(rows)[0]))
        return True

    def register_vessel(self) -> bool:
        known = {r[0] for r in self._q("SELECT mmsi FROM vessel_registry")}
        free = [v for v in self.all_vessels if v["mmsi"] not in known]
        if not free:
            return False
        self._insert_vessel(self.rng.choice(free))
        return True

    def deregister_vessel(self) -> bool:
        rows = self._q("SELECT mmsi FROM vessel_registry ORDER BY mmsi")
        if len(rows or []) <= 5:
            return False
        self._q("DELETE FROM vessel_registry WHERE mmsi = %s", (self.rng.choice(rows)[0],))  # cascades to port_calls
        return True

    def step(self) -> str | None:
        ops, weights = zip(*OPS, strict=True)
        op = self.rng.choices(ops, weights=weights)[0]
        ok = getattr(self, op)()
        self.conn.commit()
        if ok:
            self._bump(op)
            return op
        return None

    def run(self, rate_per_min: float, duration_min: float) -> dict:
        interval = 60.0 / rate_per_min
        end = time.monotonic() + duration_min * 60 if duration_min else float("inf")
        while time.monotonic() < end:
            t0 = time.monotonic()
            op = self.step()
            if op:
                log.debug("op %s", op)
            if sum(self.counts.values()) % 50 == 0 and self.counts:
                log.info("ops so far: %s", self.counts)
            time.sleep(max(0.0, interval - (time.monotonic() - t0)))
        return self.counts


def erase_request(conn, mmsi: int, note: str = "data subject request (demo)") -> int:
    with conn.cursor() as cur:
        cur.execute("INSERT INTO erasure_requests (subject_mmsi, note) VALUES (%s, %s) RETURNING request_id",
                    (mmsi, note))
        rid = cur.fetchone()[0]
    conn.commit()
    return rid


# ------------------------------------------------------------------ connection
def connect():
    import psycopg2

    pw = os.environ.get("PGPASSWORD")
    if not pw:
        for p in (Path("/run/secrets/pg_ops_password"), ROOT / "secrets" / "pg_ops_password"):
            if p.is_file():
                pw = p.read_text().strip()
                break
    return psycopg2.connect(host=os.environ.get("PGHOST", "localhost"), port=int(os.environ.get("PGPORT", "5433")),
                            user=os.environ.get("PGUSER", "ops"), dbname=os.environ.get("PGDATABASE", "portops"),
                            password=pw)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=20, help="events per minute")
    ap.add_argument("--duration-min", type=float, default=0, help="0 = run forever")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--registered", type=int, default=60, help="vessels registered at seed time")
    ap.add_argument("--recordings", default=str(ROOT / "data" / "recordings" / "**" / "*.ndjson.gz"))
    ap.add_argument("--seed-only", action="store_true")
    ap.add_argument("--erase", type=int, metavar="MMSI", help="insert an erasure request and exit")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    conn = connect()
    if args.erase:
        print(f"erasure request {erase_request(conn, args.erase)} created for subject {args.erase}")
        return
    vessels = load_static_vessels(args.recordings)
    rng = random.Random(args.seed)
    if len(vessels) < 20:
        log.warning("only %d vessels in recordings → synthetic fallback", len(vessels))
        vessels = synthetic_vessels(rng)
    log.info("%d vessels available from AIS static data", len(vessels))
    sim = Simulator(conn, vessels, args.seed)
    sim.seed(args.registered)
    if not args.seed_only:
        print(json.dumps(sim.run(args.rate, args.duration_min)))


if __name__ == "__main__":
    main()
