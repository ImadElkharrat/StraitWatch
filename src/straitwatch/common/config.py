"""Config loader: YAML files in config/ and secrets from Docker secrets or ./secrets (never from code)."""
from __future__ import annotations

import os
from functools import cache
from pathlib import Path
from typing import Any

import yaml


def project_root() -> Path:
    env = os.environ.get("STRAITWATCH_ROOT")
    return Path(env) if env else Path(__file__).resolve().parents[3]


@cache
def load_config(name: str) -> dict[str, Any]:
    """load_config("aoi") -> parsed config/aoi.yaml."""
    path = project_root() / "config" / f"{name}.yaml"
    with path.open(encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def read_secret(name: str) -> str:
    """Docker secret /run/secrets/<name>, else ./secrets/<name>, else env var <NAME> (tests only)."""
    for p in (Path("/run/secrets") / name, project_root() / "secrets" / name):
        if p.is_file():
            return p.read_text(encoding="utf-8").strip()
    val = os.environ.get(name.upper())
    if val:
        return val
    raise KeyError(f"secret '{name}' not found (run: python tools/make_secrets.py)")


def lakehouse_root() -> str:
    return os.environ.get("LAKEHOUSE_ROOT", "/lakehouse")
