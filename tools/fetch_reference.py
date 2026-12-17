"""Download external reference files into data/reference/ (S4). Safe to re-run; keeps the old file on failure."""
from __future__ import annotations

from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
SOURCES = {
    "wpi.csv": "https://msi.nga.mil/api/publications/download?key=16694622/SFH00000/UpdatedPub150.csv&type=download",
}


def main() -> None:
    for name, url in SOURCES.items():
        try:
            r = requests.get(url, timeout=120)
            ok = r.ok and not r.text.lstrip().startswith("<")
        except requests.RequestException as e:
            print(f"{name}: failed ({e})")
            continue
        if ok:
            (ROOT / "data" / "reference" / name).write_bytes(r.content)
            print(f"{name}: {len(r.content)} bytes")
        else:
            print(f"{name}: HTTP {r.status_code} — kept existing file (if any)")


if __name__ == "__main__":
    main()
