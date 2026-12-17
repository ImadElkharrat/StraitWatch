"""T0.2 — AIS feasibility spike (measurement only, not project code).

Listens to aisstream.io on the AOI bounding box for N minutes and reports:
messages/s (total and by type), distinct MMSI, receive delay (arrival - time_utc),
then applies the Go/No-Go rule of plan §3.2 (>= 10 msg/s and >= 150 MMSI in 30 min).

Usage:
    python tools/spike_ais.py --minutes 30
API key: env var AISSTREAM_API_KEY or the .env file at the repo root.
Outputs: docs/spike_ais_stats.json, docs/spike_ais_positions.png (if matplotlib),
         data/sample/spike_<ts>.ndjson.gz (raw messages, git-ignored size permitting).
"""
from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import os
import statistics
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
URL = "wss://stream.aisstream.io/v0/stream"
MSG_TYPES = [
    "PositionReport",
    "StandardClassBPositionReport",
    "ExtendedClassBPositionReport",
    "ShipStaticData",
    "StaticDataReport",
]
GO_MSG_PER_S = 10.0
GO_MMSI_30MIN = 150


def load_api_key() -> str:
    key = os.environ.get("AISSTREAM_API_KEY", "").strip()
    env_file = ROOT / ".env"
    if not key and env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.startswith("AISSTREAM_API_KEY="):
                key = line.split("=", 1)[1].strip().strip('"').strip("'")
    if not key:
        sys.exit("AISSTREAM_API_KEY missing (set it in .env)")
    return key


def load_bbox() -> dict:
    import yaml  # pyyaml

    cfg = yaml.safe_load((ROOT / "config" / "aoi.yaml").read_text(encoding="utf-8"))
    return cfg["aoi"]["bbox"]


def parse_time_utc(s: str | None) -> datetime | None:
    """aisstream time_utc looks like '2026-11-18 10:12:13.123456789 +0000 UTC'."""
    if not s:
        return None
    try:
        base = s.split(".")[0].split(" +")[0].strip()
        return datetime.strptime(base, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return None


class Stats:
    def __init__(self) -> None:
        self.total = 0
        self.bad_json = 0
        self.by_type: Counter[str] = Counter()
        self.mmsi: set[int] = set()
        self.delays: list[float] = []
        self.positions: list[tuple[float, float]] = []

    def add(self, raw: str, recv: datetime) -> dict | None:
        self.total += 1
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            self.bad_json += 1
            return None
        if "error" in msg:
            raise RuntimeError(f"aisstream error: {msg['error']}")
        self.by_type[msg.get("MessageType", "?")] += 1
        meta = msg.get("MetaData", {}) or {}
        if meta.get("MMSI") is not None:
            self.mmsi.add(meta["MMSI"])
        t = parse_time_utc(meta.get("time_utc"))
        if t is not None:
            self.delays.append((recv - t).total_seconds())
        lat, lon = meta.get("latitude"), meta.get("longitude")
        if isinstance(lat, (int, float)) and isinstance(lon, (int, float)) and len(self.positions) < 200_000:
            self.positions.append((lat, lon))
        return msg

    def report(self, seconds: float) -> dict:
        rate = self.total / seconds if seconds else 0.0
        d = sorted(self.delays)
        pct = lambda p: round(d[min(len(d) - 1, int(p * len(d)))], 2) if d else None  # noqa: E731
        return {
            "duration_s": round(seconds, 1),
            "messages": self.total,
            "bad_json": self.bad_json,
            "msg_per_s": round(rate, 2),
            "msg_per_s_by_type": {k: round(v / seconds, 3) for k, v in self.by_type.most_common()},
            "distinct_mmsi": len(self.mmsi),
            "delay_s": {"p50": pct(0.5), "p95": pct(0.95), "max": round(d[-1], 2) if d else None,
                         "mean": round(statistics.fmean(d), 2) if d else None},
            "projected_msgs_per_day": round(rate * 86400),
            "go_rule": {"msg_per_s>=10": rate >= GO_MSG_PER_S,
                        "mmsi>=150_in_30min": len(self.mmsi) >= GO_MMSI_30MIN if seconds >= 1800 else None},
        }


async def listen(minutes: float, key: str, bbox: dict, out_raw: Path, stats: Stats) -> float:
    import websockets

    sub = {
        "APIKey": key,
        "BoundingBoxes": [[[bbox["lat_min"], bbox["lon_min"]], [bbox["lat_max"], bbox["lon_max"]]]],
        "FilterMessageTypes": MSG_TYPES,
    }
    deadline = time.monotonic() + minutes * 60
    start = time.monotonic()
    reconnects = 0
    with gzip.open(out_raw, "at", encoding="utf-8") as fh:
        while time.monotonic() < deadline:
            try:
                async with websockets.connect(URL, open_timeout=10) as ws:
                    await ws.send(json.dumps(sub))  # must be sent within 3 s
                    while time.monotonic() < deadline:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=max(1, deadline - time.monotonic()))
                        except asyncio.TimeoutError:
                            break
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", "replace")
                        stats.add(raw, datetime.now(timezone.utc))
                        fh.write(raw.strip() + "\n")
                        if stats.total % 500 == 0:
                            el = time.monotonic() - start
                            print(f"[{el:6.0f}s] msgs={stats.total} rate={stats.total/el:.1f}/s mmsi={len(stats.mmsi)}",
                                  flush=True)
            except RuntimeError:
                raise
            except Exception as e:  # network hiccup → back-off and reconnect
                reconnects += 1
                print(f"connection error ({e!r}), reconnect #{reconnects} in {min(30, 2 ** reconnects)} s", flush=True)
                await asyncio.sleep(min(30, 2 ** reconnects))
    return time.monotonic() - start


def plot(positions: list[tuple[float, float]], bbox: dict, path: Path) -> bool:
    try:
        import matplotlib

        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return False
    fig, ax = plt.subplots(figsize=(9, 6))
    if positions:
        lats, lons = zip(*positions, strict=True)
        ax.scatter(lons, lats, s=1, alpha=0.4)
    ax.set_xlim(bbox["lon_min"], bbox["lon_max"])
    ax.set_ylim(bbox["lat_min"], bbox["lat_max"])
    ax.set_xlabel("longitude")
    ax.set_ylabel("latitude")
    ax.set_title(f"AIS positions — spike ({len(positions)} points)")
    fig.savefig(path, dpi=120, bbox_inches="tight")
    return True


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=30)
    ap.add_argument("--bbox", help="override AOI: lat_min,lon_min,lat_max,lon_max")
    ap.add_argument("--tag", default="", help="suffix for output files, e.g. 'wide'")
    args = ap.parse_args()
    key, bbox = load_api_key(), load_bbox()
    if args.bbox:
        vals = [float(v) for v in args.bbox.split(",")]
        bbox = dict(zip(["lat_min", "lon_min", "lat_max", "lon_max"], vals, strict=True))
    sfx = f"_{args.tag}" if args.tag else ""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out_raw = ROOT / "data" / "sample" / f"spike{sfx}_{ts}.ndjson.gz"
    stats = Stats()
    print(f"listening {args.minutes} min on bbox {bbox} …", flush=True)
    seconds = asyncio.run(listen(args.minutes, key, bbox, out_raw, stats))
    rep = stats.report(seconds)
    rep["bbox"], rep["started_utc"], rep["raw_file"] = bbox, ts, str(out_raw.relative_to(ROOT))
    (ROOT / "docs" / f"spike_ais_stats{sfx}.json").write_text(json.dumps(rep, indent=2), encoding="utf-8")
    rep["map"] = plot(stats.positions, bbox, ROOT / "docs" / f"spike_ais_positions{sfx}.png")
    print(json.dumps(rep, indent=2))


if __name__ == "__main__":
    main()
