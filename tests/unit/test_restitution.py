"""WP8 — restitution as code: catalogue DDL and dashboard definitions stay consistent with the table registry."""
from __future__ import annotations

import importlib.util
import json
import sys
import zipfile
from pathlib import Path
from urllib.parse import urlsplit

import yaml

ROOT = Path(__file__).resolve().parents[2]


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "tools" / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_ddl_registers_every_table_by_location():
    gen = _load("gen_ddl")
    from straitwatch.common.tables import BRONZE, GOLD, GOLD_DQ, GOLD_ML, SILVER
    text = "".join([gen.ddl(BRONZE, "bronze"), gen.ddl(SILVER, "silver"),
                    gen.ddl({**GOLD, **GOLD_DQ, **GOLD_ML}, "gold")])
    for t in [*BRONZE.values(), *SILVER.values(), *GOLD.values(), *GOLD_DQ.values(), *GOLD_ML.values()]:
        assert f"CREATE TABLE IF NOT EXISTS {t.name} USING DELTA LOCATION '{t.path}'" in text
    assert "gold.v_traffic_unified" in gen.UNIFIED_VIEW and "batch_state" in gen.UNIFIED_VIEW


def test_four_superset_dashboards_use_declared_datasets_only():
    sa = _load("superset_assets")
    dash = sa.dashboards()
    assert len(dash) == 4
    declared = set(sa.PHYSICAL) | set(sa.VIRTUAL)
    for required in ("v_traffic_unified", "cube_traffic", "anomaly_events", "ml_eval", "dq_results",
                     "reconciliation_audit"):
        assert required in declared                      # T8.1 dataset list
    for d in dash:
        assert d["charts"] and all(c["ds"] in declared for c in d["charts"])
        assert all(c["name"].startswith(sa.PREFIX) for c in d["charts"])   # idempotent cleanup relies on it
        assert all(c["width"] <= 12 for c in d["charts"])
    for c in (c for d in dash for c in d["charts"]):
        json.dumps(sa.params_of(c, 1)) and json.dumps(sa.query_of(c))      # serialisable for the API
        assert "SELECT" not in " ".join(x["sqlExpression"] for x in c["filters"]).upper()  # no ad-hoc sub-query

    with zipfile.ZipFile(ROOT / "infra" / "superset" / "assets" / "straitwatch_dashboards.zip") as bundle:
        (database_file,) = [name for name in bundle.namelist() if "/databases/" in name and name.endswith(".yaml")]
        database = yaml.safe_load(bundle.read(database_file))
    uri = urlsplit(database["sqlalchemy_uri"])
    assert uri.username == sa.SQLA_USER and uri.password is None
    assert database["extra"]["engine_params"]["connect_args"]["auth"] == "CUSTOM"


def test_grafana_dashboards_are_generated_and_valid():
    for name in ("live/straitwatch_live_ops.json", "platform/straitwatch_platform_health.json"):
        d = json.loads((ROOT / "infra" / "grafana" / "dashboards" / name).read_text(encoding="utf-8"))
        assert d["panels"] and all(p["datasource"]["uid"] == "serving-pg" for p in d["panels"])
