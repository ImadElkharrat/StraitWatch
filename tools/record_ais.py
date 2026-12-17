"""T0.4 — AIS recorder: aisstream.io → hourly NDJSON.gz files (raw payload, unchanged).

Files:   data/recordings/YYYY/MM/DD/ais_YYYYMMDDTHH.ndjson.gz   (UTC hour of arrival)
Report:  data/recordings/coverage.csv  (one line per closed hour: messages, distinct MMSI, reconnects)

- Subscribes to config/aoi.yaml#ingest_bbox (ADR-002), message types of plan §4.2.
- Reconnects with exponential back-off; forces a reconnect if the feed is silent for --stale-s seconds.
- Each line is the raw JSON as received, so a replay sends exactly what the live feed sent.
Run:  python tools/record_ais.py          (or the `ais-recorder` service in docker-compose.yml)
"""
from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import logging
import os
import signal
from datetime import datetime, timezone
from pathlib import Path

import yaml

ROOT = Path(os.environ.get("STRAITWATCH_ROOT", Path(__file__).resolve().parents[1]))
URL = "wss://stream.aisstream.io/v0/stream"
MSG_TYPES = ["PositionReport", "StandardClassBPositionReport", "ExtendedClassBPositionReport",
             "ShipStaticData", "StaticDataReport"]
log = logging.getLogger("record_ais")


def api_key() -> str:
    key = os.environ.get("AISSTREAM_API_KEY", "").strip()
    env = ROOT / ".env"
    if not key and env.exists():
        for line in env.read_text(encoding="utf-8").splitlines():
            if line.startswith("AISSTREAM_API_KEY="):
                key = line.split("=", 1)[1].strip().strip("\"'")
    if not key:
        raise SystemExit("AISSTREAM_API_KEY missing")
    return key


def ingest_bbox() -> dict:
    cfg = yaml.safe_load((ROOT / "config" / "aoi.yaml").read_text(encoding="utf-8"))
    return cfg.get("ingest_bbox") or cfg["aoi"]["bbox"]


class HourlyWriter:
    """Writes lines into one gzip file per UTC hour; logs coverage when an hour closes."""

    def __init__(self, out_dir: Path) -> None:
        self.out_dir = out_dir
        self.hour: str | None = None
        self.fh = None
        self.count = 0
        self.mmsi: set = set()
        self.reconnects = 0

    def path_for(self, hour: str) -> Path:
        d = self.out_dir / hour[0:4] / hour[4:6] / hour[6:8]
        d.mkdir(parents=True, exist_ok=True)
        return d / f"ais_{hour}.ndjson.gz"

    def write(self, raw: str, now: datetime) -> None:
        hour = now.strftime("%Y%m%dT%H")
        if hour != self.hour:
            self.rotate(hour)
        self.fh.write(raw.strip() + "\n")
        self.count += 1
        try:
            mmsi = json.loads(raw).get("MetaData", {}).get("MMSI")
            if mmsi is not None:
                self.mmsi.add(mmsi)
        except json.JSONDecodeError:
            pass

    def rotate(self, new_hour: str | None) -> None:
        if self.fh is not None:
            self.fh.close()
            cov = self.out_dir / "coverage.csv"
            new = not cov.exists()
            with cov.open("a", encoding="utf-8") as c:
                if new:
                    c.write("hour_utc,messages,distinct_mmsi,reconnects\n")
                c.write(f"{self.hour},{self.count},{len(self.mmsi)},{self.reconnects}\n")
            log.info("closed hour %s: %d msgs, %d MMSI", self.hour, self.count, len(self.mmsi))
        self.hour, self.count, self.mmsi, self.reconnects = new_hour, 0, set(), 0
        # append mode: a restart inside the same hour continues the same file (gzip multi-member is valid)
        self.fh = gzip.open(self.path_for(new_hour), "at", encoding="utf-8") if new_hour else None

    def flush(self) -> None:
        if self.fh is not None:
            self.fh.flush()


async def run(out_dir: Path, stale_s: float, stop: asyncio.Event) -> None:
    import websockets

    sub = {"APIKey": api_key(), "FilterMessageTypes": MSG_TYPES}
    bb = ingest_bbox()
    sub["BoundingBoxes"] = [[[bb["lat_min"], bb["lon_min"]], [bb["lat_max"], bb["lon_max"]]]]
    writer = HourlyWriter(out_dir)
    backoff = 1
    log.info("recording bbox %s into %s", bb, out_dir)
    try:
        while not stop.is_set():
            try:
                async with websockets.connect(URL, open_timeout=15, ping_interval=20) as ws:
                    await ws.send(json.dumps(sub))  # must go out within 3 s of connecting
                    log.info("connected")
                    backoff = 1
                    last_flush = asyncio.get_running_loop().time()
                    while not stop.is_set():
                        raw = await asyncio.wait_for(ws.recv(), timeout=stale_s)
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8", "replace")
                        if '"error"' in raw[:40]:
                            raise RuntimeError(raw)
                        writer.write(raw, datetime.now(timezone.utc))
                        if asyncio.get_running_loop().time() - last_flush > 30:
                            writer.flush()
                            last_flush = asyncio.get_running_loop().time()
            except asyncio.TimeoutError:
                log.warning("feed silent for %.0f s → reconnect", stale_s)
            except Exception as e:  # network errors, server close, API error
                log.warning("connection lost: %r", e)
            if stop.is_set():
                break
            writer.reconnects += 1
            writer.flush()
            log.info("reconnect in %d s", backoff)
            try:
                await asyncio.wait_for(stop.wait(), timeout=backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * 2, 60)
    finally:
        writer.rotate(None)  # close the file and log coverage of the open hour


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=str(ROOT / "data" / "recordings"))
    ap.add_argument("--stale-s", type=float, default=300)
    ap.add_argument("--minutes", type=float, default=0, help="stop after N minutes (0 = forever)")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    async def _main() -> None:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop.set)
            except NotImplementedError:  # Windows
                pass
        if args.minutes:
            loop.call_later(args.minutes * 60, stop.set)
        await run(Path(args.out), args.stale_s, stop)

    asyncio.run(_main())


if __name__ == "__main__":
    main()
