"""Minimal NiFi 2.x REST client used by tools/nifi_deploy.py (HTTPS, single-user token auth)."""
from __future__ import annotations

import time
from pathlib import Path

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)  # NiFi self-signed certificate (dev)
ROOT = Path(__file__).resolve().parents[1]


class NiFi:
    def __init__(self, base="https://localhost:8443/nifi-api", user="admin", password=None):
        self.base = base
        password = password or (ROOT / "secrets" / "nifi_password").read_text().strip()
        tok = requests.post(f"{base}/access/token", data={"username": user, "password": password}, verify=False,
                            timeout=30)
        tok.raise_for_status()
        self.s = requests.Session()
        self.s.verify = False
        self.s.headers["Authorization"] = f"Bearer {tok.text}"

    # ---- raw
    def get(self, path, **kw):
        r = self.s.get(self.base + path, timeout=60, **kw)
        r.raise_for_status()
        return r.json()

    def post(self, path, body):
        r = self.s.post(self.base + path, json=body, timeout=60)
        if not r.ok:
            raise RuntimeError(f"POST {path} → {r.status_code}: {r.text[:500]}")
        return r.json()

    def put(self, path, body):
        r = self.s.put(self.base + path, json=body, timeout=60)
        if not r.ok:
            raise RuntimeError(f"PUT {path} → {r.status_code}: {r.text[:500]}")
        return r.json()

    def delete(self, path, **params):
        r = self.s.delete(self.base + path, params=params, timeout=60)
        if not r.ok:
            raise RuntimeError(f"DELETE {path} → {r.status_code}: {r.text[:500]}")
        return r.json() if r.text else {}

    # ---- helpers
    def root_id(self) -> str:
        return self.get("/flow/process-groups/root")["processGroupFlow"]["id"]


    @staticmethod
    def rev(entity) -> dict:
        return {"version": entity["revision"]["version"]}

    def wait(self, cond, timeout=60, step=1.0):
        end = time.time() + timeout
        while time.time() < end:
            if cond():
                return True
            time.sleep(step)
        return False
