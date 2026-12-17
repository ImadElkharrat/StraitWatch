"""T9.2 — access matrix as code (plan §8 WP9) for Superset, Grafana and Airflow. Idempotent.

| role          | Superset                                  | Grafana                         | Airflow |
|---------------|-------------------------------------------|---------------------------------|---------|
| viewer        | executive dashboard only, no SQL Lab      | Live folder (viewer)            | —       |
| analyst       | all dashboards + SQL Lab on Gold and the  | Live (viewer) + own folder      | viewer  |
|               | pseudonymised Silver tables (no quarantine, no Bronze) | (editor)           |         |
| data_engineer | Alpha (dataset admin) + SQL Lab           | org Admin                       | admin   |
| dpo_auditor   | data quality & governance dashboard only  | Platform folder (viewer)        | viewer  |
PostgreSQL grants (incl. the vault) are in infra/postgres/roles.sql. Passwords: secrets/user_<role>_password.

Run: python tools/rbac_setup.py [--only superset|grafana|airflow]
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
from superset_assets import DB_NAME, SILVER_PSEUDONYMOUS, Superset  # noqa: E402

ROLES = ["viewer", "analyst", "data_engineer", "dpo_auditor"]


def pw(role: str) -> str:
    return (ROOT / "secrets" / f"user_{role}_password").read_text(encoding="utf-8").strip()


# ---------------------------------------------------------------- Superset
def superset(url: str) -> dict:
    api = Superset(url, (ROOT / "secrets" / "superset_admin_password").read_text(encoding="utf-8").strip())

    def lst(path: str, flt: list | None = None) -> list[dict]:
        out, page = [], 0
        while True:
            q = {"page_size": 100, "page": page}
            if flt:
                q["filters"] = flt
            r = api.call("GET", path, params={"q": json.dumps(q)})
            out += r["result"]
            if len(out) >= r["count"] or not r["result"]:
                return out
            page += 1

    db = api.find("database", "database_name", "eq", DB_NAME)[0]
    datasets = {f"{d['schema']}.{d['table_name']}": d["id"]
                for d in api.find("dataset", "database", "rel_o_m", db["id"])}
    for t in SILVER_PSEUDONYMOUS:                   # not exported with the dashboards (no chart uses them)
        if f"silver.{t}" not in datasets:
            datasets[f"silver.{t}"] = api.call("POST", "dataset/", json={"database": db["id"], "schema": "silver",
                                                                         "table_name": t})["id"]
    pvms = lst("security/permissions-resources/")
    by_name = {(p["permission"]["name"], p["view_menu"]["name"]): p["id"] for p in pvms}

    def ds_perm(ds_id: int) -> int:
        return next(i for (perm, vm), i in by_name.items()
                    if perm == "datasource_access" and vm.endswith(f"(id:{ds_id})"))

    def schema_perm(schema: str) -> int:
        return next(i for (perm, vm), i in by_name.items()
                    if perm == "schema_access" and vm.startswith(f"[{DB_NAME}]") and vm.endswith(f"[{schema}]"))

    roles = {r["name"]: r["id"] for r in lst("security/roles/")}

    def role(name: str, perm_ids: list[int]) -> int:
        rid = roles.get(name) or api.call("POST", "security/roles/", json={"name": name})["id"]
        roles[name] = rid
        api.call("POST", f"security/roles/{rid}/permissions", json={"permission_view_menu_ids": sorted(set(perm_ids))})
        return rid

    # SQL Lab of the analyst: Gold schema + pseudonymised Silver tables (checked per table by Superset)
    analyst_perms = [schema_perm("gold")] + [ds_perm(datasets[f"silver.{t}"]) for t in SILVER_PSEUDONYMOUS] + \
        [ds_perm(i) for k, i in datasets.items() if k.startswith("gold.")]
    r_viewer = role("SW_Viewer", [])              # access through DASHBOARD_RBAC only
    r_analyst = role("SW_Analyst", analyst_perms)
    r_dpo = role("SW_DPO", [])
    # database-wide access is deliberately NOT granted (only Admin / data_engineer through Alpha)

    dash = {d["slug"]: d["id"] for d in api.find("dashboard", "dashboard_title", "sw", "StraitWatch")}
    dash_roles = {"sw-executive": [r_viewer, r_analyst], "sw-anomalies": [r_analyst], "sw-ml": [r_analyst],
                  "sw-quality": [r_analyst, r_dpo]}
    for slug, rids in dash_roles.items():
        api.call("PUT", f"dashboard/{dash[slug]}", json={"roles": rids})

    users = {u["username"]: u["id"] for u in lst("security/users/")}
    member = {"viewer": ["Gamma", "SW_Viewer"], "analyst": ["Gamma", "sql_lab", "SW_Analyst"],
              "data_engineer": ["Alpha", "sql_lab"], "dpo_auditor": ["Gamma", "SW_DPO"]}
    for u, rnames in member.items():
        body = {"first_name": u.replace("_", " ").title(), "last_name": "StraitWatch", "username": u,
                "email": f"{u}@straitwatch.local", "active": True, "roles": [roles[n] for n in rnames],
                "password": pw(u)}
        if u in users:
            api.call("PUT", f"security/users/{users[u]}", json=body)
        else:
            api.call("POST", "security/users/", json=body)
    return {"roles": {n: roles[n] for n in ("SW_Viewer", "SW_Analyst", "SW_DPO")}, "dashboards": dash_roles,
            "users": list(member), "analyst_perms": len(set(analyst_perms))}


# ---------------------------------------------------------------- Grafana
def grafana(url: str) -> dict:
    s = requests.Session()
    s.auth = ("admin", (ROOT / "secrets" / "grafana_admin_password").read_text(encoding="utf-8").strip())

    def call(method, path, **kw):
        r = s.request(method, f"{url}/api/{path}", **kw)
        if r.status_code >= 400 and r.status_code != 409:
            raise RuntimeError(f"{method} {path} -> {r.status_code} {r.text[:200]}")
        return r.json() if r.content else {}

    org_role = {"viewer": "Viewer", "analyst": "Viewer", "data_engineer": "Admin", "dpo_auditor": "Viewer"}
    uid = {}
    for u, orole in org_role.items():
        found = s.get(f"{url}/api/users/lookup", params={"loginOrEmail": u})
        if found.status_code == 200:
            uid[u] = found.json()["id"]
            call("PUT", f"admin/users/{uid[u]}/password", json={"password": pw(u)})
        else:
            uid[u] = call("POST", "admin/users", json={"name": u, "login": u, "email": f"{u}@straitwatch.local",
                                                        "password": pw(u)})["id"]
        call("PATCH", f"org/users/{uid[u]}", json={"role": orole})
    teams = {}
    for team, members in (("analysts", ["analyst"]), ("data-engineering", ["data_engineer"]), ("dpo", ["dpo_auditor"])):
        t = call("GET", "teams/search", params={"name": team})["teams"]
        teams[team] = t[0]["id"] if t else call("POST", "teams", json={"name": team})["teamId"]
        for m in members:
            call("POST", f"teams/{teams[team]}/members", json={"userId": uid[m]})
    # obsolete StraitWatch folders (old single folder, duplicates) are removed only when EMPTY
    keep = {"sw-live", "sw-platform"}
    for f in call("GET", "folders"):
        if f["title"].startswith("StraitWatch") and f["uid"] not in keep and f["title"] != "StraitWatch — Alertes":
            counts = call("GET", f"folders/{f['uid']}/counts")
            if not any(counts.values()):
                call("DELETE", f"folders/{f['uid']}")
    folders = {f["title"]: f["uid"] for f in call("GET", "folders")}
    if "Analyst workspace" not in folders:
        folders["Analyst workspace"] = call("POST", "folders", json={"title": "Analyst workspace"})["uid"]
    # permission: 1 = View, 2 = Edit, 4 = Admin. Items REPLACE the folder ACL (no implicit Viewer/Editor role).
    acl = {
        "StraitWatch — Live": [{"role": "Viewer", "permission": 1}, {"teamId": teams["data-engineering"],
                                                                        "permission": 4}],
        "StraitWatch — Plateforme": [{"teamId": teams["dpo"], "permission": 1},
                                     {"teamId": teams["data-engineering"], "permission": 4}],
        "StraitWatch — Alertes": [{"teamId": teams["dpo"], "permission": 1},
                                  {"teamId": teams["data-engineering"], "permission": 4}],
        "Analyst workspace": [{"teamId": teams["analysts"], "permission": 2},
                              {"teamId": teams["data-engineering"], "permission": 4}],
    }
    for title, items in acl.items():
        call("POST", f"folders/{folders[title]}/permissions", json={"items": items})
    return {"users": org_role, "teams": teams, "folders": list(acl)}


# ---------------------------------------------------------------- Airflow
def airflow() -> dict:
    """SimpleAuthManager: users + roles come from compose (AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS); passwords from
    this file (git-ignored ./secrets). Airflow roles: viewer (read-only), admin. viewer has no Airflow account."""
    d = ROOT / "secrets" / "airflow_auth"
    d.mkdir(exist_ok=True)
    adm = ROOT / "secrets" / "airflow_admin_password"
    if not adm.exists():
        import secrets as _s
        adm.write_text(_s.token_urlsafe(16), encoding="utf-8", newline="")
    users = {"admin": adm.read_text(encoding="utf-8").strip(), "data_engineer": pw("data_engineer"),
             "analyst": pw("analyst"), "dpo_auditor": pw("dpo_auditor")}
    (d / "passwords.json").write_text(json.dumps(users) + "\n", encoding="utf-8", newline="")
    return {"users": list(users), "file": "secrets/airflow_auth/passwords.json"}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=["superset", "grafana", "airflow"])
    ap.add_argument("--superset-url", default="http://localhost:8088")
    ap.add_argument("--grafana-url", default="http://localhost:3000")
    a = ap.parse_args()
    out = {}
    for name, fn in (("airflow", airflow), ("superset", lambda: superset(a.superset_url)),
                     ("grafana", lambda: grafana(a.grafana_url))):
        if a.only in (None, name):
            out[name] = fn()
    print("RBAC", json.dumps(out, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
