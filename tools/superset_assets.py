"""T8.1/T8.2 — build the Superset assets as code through the REST API, verify them, export them.

  1. database connection "StraitWatch Lakehouse" → Spark Thrift Server (hive://, CUSTOM auth, svc_superset)
  2. datasets (Gold tables + 1 virtual dataset on the Silver quarantine)
  3. charts + 4 dashboards: Executive traffic · Anomalies & risk · ML performance · Data quality & governance
  4. every chart's data endpoint is called → must return rows
  5. export → infra/superset/assets/straitwatch_dashboards.zip (imported by infra/superset/init.sh on a fresh stack)

Idempotent: previous StraitWatch objects are deleted first.
Run:  python tools/superset_assets.py [--url http://localhost:8088] [--verify-only]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
DB_NAME = "StraitWatch Lakehouse (Spark SQL)"
SQLA_USER = "svc_superset"   # Thrift Server account (CUSTOM auth); password from secrets/thrift_superset_password
SQLA_URI = f"hive://{SQLA_USER}@spark-thrift:10000/default"
PREFIX = "SW · "          # every chart name starts with it (idempotent cleanup)
ASSETS = ROOT / "infra" / "superset" / "assets" / "straitwatch_dashboards.zip"

# ---------------------------------------------------------------- datasets
PHYSICAL = ["v_traffic_unified", "cube_traffic", "anomaly_events", "ml_eval", "dq_results", "reconciliation_audit",
            "congestion_hourly", "eta_predictions", "transits"]
# pseudonymised Silver tables exposed to the analyst role in SQL Lab (T9.2). NOT silver.ais_quarantine (raw payload).
SILVER_PSEUDONYMOUS = ["ais_position", "ais_static", "port_calls", "vessel_registry"]
VIRTUAL = {
    # latest evaluation of each model (ad-hoc sub-queries are refused by Superset → virtual dataset)
    "ml_eval_latest": (
        "SELECT run_id, model_version, model, region, split, metric, slice, value, eval_ts\n"
        "FROM (SELECT *, dense_rank() OVER (PARTITION BY model ORDER BY eval_ts DESC) AS rk FROM gold.ml_eval) e\n"
        "WHERE rk = 1"),
    "quarantine_by_reason": (
        "SELECT reason, quarantine_date, count(*) AS rows_quarantined\n"
        "FROM silver.ais_quarantine LATERAL VIEW explode(dq_reasons) r AS reason\n"
        "GROUP BY reason, quarantine_date"),
}


# ---------------------------------------------------------------- chart helpers
def _h(text: str) -> str:
    return hashlib.md5(text.encode("utf-8")).hexdigest()[:10]   # deterministic ids → reproducible export


def m(sql: str, label: str) -> dict:
    """Ad-hoc SQL metric."""
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label, "optionName": f"metric_{_h(sql + label)}"}


def f(sql: str) -> dict:
    """Ad-hoc SQL WHERE filter."""
    return {"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE", "filterOptionName": f"filter_{_h(sql)}"}




def chart(name, ds, viz, *, metrics=(), groupby=(), x=None, grain=None, filters=(), columns=(), order=None,
          limit=1000, width=4, height=50, extra=None):
    """One chart spec → (params for the UI, query for the data API, layout)."""
    return {"name": PREFIX + name, "ds": ds, "viz": viz, "metrics": list(metrics), "groupby": list(groupby), "x": x,
            "grain": grain, "filters": list(filters), "columns": list(columns), "order": order, "limit": limit,
            "width": width, "height": height, "extra": extra or {}}


def params_of(c: dict, ds_id: int) -> dict:
    p = {"viz_type": c["viz"], "datasource": f"{ds_id}__table", "adhoc_filters": c["filters"],
         "time_range": "No filter", "row_limit": c["limit"], "color_scheme": "supersetColors"}
    viz = c["viz"]
    if viz in ("big_number_total", "big_number"):
        p.update(metric=c["metrics"][0], header_font_size=0.4, subheader_font_size=0.15,
                 y_axis_format="SMART_NUMBER")
        if viz == "big_number":
            p.update(x_axis=c["x"], time_grain_sqla=c["grain"], show_trend_line=True, start_y_axis_at_zero=True)
    elif viz in ("echarts_timeseries_bar", "echarts_timeseries_line"):
        p.update(x_axis=c["x"], metrics=c["metrics"], groupby=c["groupby"], show_legend=True,
                 legendOrientation="top", rich_tooltip=True, y_axis_format="SMART_NUMBER", truncateYAxis=False,
                 x_axis_sort_asc=True, sort_series_type="sum", orientation="vertical")
        if c["grain"]:
            p["time_grain_sqla"] = c["grain"]
    elif viz == "pie":
        p.update(groupby=c["groupby"], metric=c["metrics"][0], show_labels=True, show_legend=True,
                 label_type="key_percent", donut=True, innerRadius=35, outerRadius=70, sort_by_metric=True)
    elif viz == "heatmap_v2":
        p.update(x_axis=c["x"], groupby=c["groupby"][0], metric=c["metrics"][0], normalize_across="heatmap",
                 legend_type="continuous", linear_color_scheme="blue_white_yellow", show_values=True,
                 sort_x_axis="alpha_asc", sort_y_axis="alpha_asc", value_bounds=[None, None])
    elif viz == "pivot_table_v2":
        p.update(groupbyRows=c["groupby"], groupbyColumns=c["columns"], metrics=c["metrics"],
                 aggregateFunction="Sum", rowTotals=True, colTotals=True, valueFormat="SMART_NUMBER")
    elif viz == "table":
        if c["columns"]:
            p.update(query_mode="raw", all_columns=c["columns"],
                     order_by_cols=[json.dumps([c["order"][0], c["order"][1]])] if c["order"] else [])
        else:
            p.update(query_mode="aggregate", groupby=c["groupby"], metrics=c["metrics"],
                     timeseries_limit_metric=c["metrics"][0] if c["metrics"] else None, order_desc=True)
        p.update(table_timestamp_format="%Y-%m-%d %H:%M", page_length=20, include_search=True)
    p.update(c["extra"])
    return p


def query_of(c: dict) -> dict:
    """Query object for /api/v1/chart/data (what the UI would send)."""
    cols: list = []
    viz = c["viz"]
    if c["x"]:
        if c["grain"]:
            cols.append({"timeGrain": c["grain"], "columnType": "BASE_AXIS", "sqlExpression": c["x"],
                         "label": c["x"], "expressionType": "SQL"})
        else:
            cols.append(c["x"])
    cols += c["groupby"]
    if viz == "pivot_table_v2":
        cols += c["columns"]
    q = {"filters": [], "extras": {"where": " AND ".join(f"({x['sqlExpression']})" for x in c["filters"]),
                                   "having": ""},
         "applied_time_extras": {}, "row_limit": c["limit"], "series_limit": 0, "order_desc": True,
         "time_range": "No filter", "url_params": {}, "custom_params": {}, "custom_form_data": {}}
    if viz == "table" and c["columns"]:
        q.update(columns=c["columns"], metrics=[],
                 orderby=[[c["order"][0], c["order"][1]]] if c["order"] else [])
    else:
        q.update(columns=cols, metrics=c["metrics"], orderby=[[c["metrics"][0], False]] if c["metrics"] else [])
    if viz == "big_number_total":
        q["columns"] = []
    return q


# ---------------------------------------------------------------- the four dashboards
def dashboards() -> list[dict]:
    msgs, vessels = m("SUM(msgs)", "messages"), m("SUM(vessels)", "navires (somme horaire)")
    eb, wb = m("SUM(transits_eb)", "transits vers l'est (EB)"), m("SUM(transits_wb)", "transits vers l'ouest (WB)")
    n = m("COUNT(*)", "événements")
    gid17, gid9 = f("gid = 17"), f("gid = 9")   # cube grouping sets: (hour, zone, type) and (day, zone, type)
    mae = m("MAX(value)", "MAE (min)")
    within = m("MAX(value)", "% à ± 5 min")
    return [
        {"slug": "sw-executive", "title": "StraitWatch — 1. Trafic (vue direction)",
         "intro": "**Vue direction du trafic dans le détroit.** Source : `gold.v_traffic_unified` (vue Lambda : "
                  "batch jusqu'au watermark, couche vitesse après), cube Spark SQL `gold.cube_traffic`, "
                  "indice de congestion `gold.congestion_hourly`. Filtres : zone, type de navire.",
         "filters": [("zone_id", "Zone"), ("ship_type_group", "Type de navire")], "filter_ds": "v_traffic_unified",
         "charts": [
             chart("Messages AIS (batch + vitesse)", "v_traffic_unified", "big_number_total", metrics=[msgs]),
             chart("Transits à la porte G1 (EB + WB)", "v_traffic_unified", "big_number_total",
                   metrics=[m("SUM(coalesce(transits_eb,0) + coalesce(transits_wb,0))", "transits")]),
             chart("Indice de congestion (Tanger Med)", "congestion_hourly", "big_number",
                   metrics=[m("MAX(congestion_index)", "indice de congestion")], x="hour_ts", grain="PT1H"),
             chart("Messages par heure — couche batch vs vitesse (Lambda)", "v_traffic_unified",
                   "echarts_timeseries_bar", metrics=[msgs], groupby=["source"], x="hour_ts", grain="PT1H",
                   width=8, extra={"stack": "Stack"}),
             chart("Messages par zone", "v_traffic_unified", "pie", metrics=[msgs], groupby=["zone_id"]),
             chart("Transits horaires par direction (EB / WB)", "v_traffic_unified", "echarts_timeseries_line",
                   metrics=[eb, wb], x="hour_ts", grain="PT1H", width=6),
             chart("Cube : messages par heure du jour × type de navire", "cube_traffic", "heatmap_v2",
                   metrics=[msgs], groupby=["ship_type_group"], x="hour_of_day", filters=[gid17], width=6),
             chart("Cube : navires par jour × zone × type", "cube_traffic", "pivot_table_v2", metrics=[vessels],
                   groupby=["day", "zone_id"], columns=["ship_type_group"], filters=[gid9], width=12, height=60),
         ]},
        {"slug": "sw-anomalies", "title": "StraitWatch — 2. Anomalies et risque",
         "intro": "**Anomalies de comportement des navires** (`gold.anomaly_events`) : `AIS_SILENCE` (≥ 15 min "
                  "sans message après SOG > 3 nd), `POSITION_JUMP` (vitesse implicite > 60 nd), `LOITERING` "
                  "(SOG < 1 nd hors port > 60 min). Les navires sont **pseudonymisés** (`vessel_token`).",
         "filters": [("type", "Type d'anomalie"), ("severity", "Sévérité")], "filter_ds": "anomaly_events",
         "charts": [
             chart("Anomalies détectées", "anomaly_events", "big_number_total", metrics=[n], width=3),
             chart("Navires concernés", "anomaly_events", "big_number_total",
                   metrics=[m("COUNT(DISTINCT vessel_token)", "navires")], width=3),
             chart("Répartition par type", "anomaly_events", "pie", metrics=[n], groupby=["type"], width=3),
             chart("Répartition par sévérité", "anomaly_events", "pie", metrics=[n], groupby=["severity"],
                   width=3),
             chart("Anomalies par heure et par type", "anomaly_events", "echarts_timeseries_bar", metrics=[n],
                   groupby=["type"], x="event_ts", grain="PT1H", width=8, extra={"stack": "Stack"}),
             chart("Navires les plus signalés (top 10)", "anomaly_events", "table", metrics=[n],
                   groupby=["vessel_token"], limit=10, width=4),
             chart("Journal des anomalies (les plus récentes)", "anomaly_events", "table",
                   columns=["event_ts", "type", "severity", "vessel_token", "lat", "lon", "details", "status",
                            "layer"], order=("event_ts", False), limit=200, width=12, height=60),
         ]},
        {"slug": "sw-ml", "title": "StraitWatch — 3. Performance du modèle ETA",
         "intro": "**Modèle ETA à la porte** (GBT MLlib, ADR-008 : entraîné sur l'archive DMA, porte de Skagen) "
                  "comparé à la **baseline naïve** distance ÷ vitesse. Dernière évaluation de chaque modèle "
                  "(`gold.ml_eval`) ; prédictions `gold.eta_predictions`.",
         "filters": [], "filter_ds": None,
         "charts": [
             chart("MAE modèle GBT (min, test)", "ml_eval_latest", "big_number_total", metrics=[mae],
                   filters=[f("model = 'gbt' AND metric = 'mae' AND slice = 'all'")], width=3),
             chart("MAE baseline naïve (min, test)", "ml_eval_latest", "big_number_total", metrics=[mae],
                   filters=[f("model = 'baseline' AND metric = 'mae' AND slice = 'all'")], width=3),
             chart("Prédictions à ± 5 min — GBT (%)", "ml_eval_latest", "big_number_total", metrics=[within],
                   filters=[f("model = 'gbt' AND metric = 'pct_within_5min' AND slice = 'all'")],
                   width=3),
             chart("Prédictions évaluées (jeu de test)", "ml_eval_latest", "big_number_total",
                   metrics=[m("MAX(value)", "n")],
                   filters=[f("model = 'gbt' AND metric = 'n' AND slice = 'all'")], width=3),
             chart("Erreur absolue moyenne par tranche de distance", "ml_eval_latest", "echarts_timeseries_bar",
                   metrics=[mae], groupby=["model"], x="slice",
                   filters=[f("metric = 'mae' AND slice LIKE 'dist_%'")], width=6),
             chart("Part des ETA à ± 5 min par tranche de distance", "ml_eval_latest", "echarts_timeseries_bar",
                   metrics=[within], groupby=["model"], x="slice",
                   filters=[f("metric = 'pct_within_5min' AND slice LIKE 'dist_%'")], width=6),
             chart("Erreur absolue moyenne par type de navire", "ml_eval_latest", "echarts_timeseries_bar",
                   metrics=[mae], groupby=["model"], x="slice",
                   filters=[f("metric = 'mae' AND slice LIKE 'type_%'")], width=6),
             chart("Tableau d'évaluation (dernier run)", "ml_eval_latest", "pivot_table_v2",
                   metrics=[m("MAX(value)", "valeur")], groupby=["metric", "slice"], columns=["model"],
                   filters=[], width=6, extra={"rowTotals": False, "colTotals": False}),
             chart("ETA prédites vs naïves (échantillon)", "eta_predictions", "table",
                   columns=["event_ts", "vessel_token", "eta_pred_min", "naive_eta_min", "model_version",
                            "region"], order=("event_ts", False), limit=200, width=12, height=60),
         ]},
        {"slug": "sw-quality", "title": "StraitWatch — 4. Qualité des données et gouvernance",
         "intro": "**Qualité et gouvernance.** Taux de succès Great Expectations par lot (`gold.dq_results`), "
                  "quarantaine Silver par motif, **réconciliation Lambda** vitesse vs batch "
                  "(`gold.reconciliation_audit`, ADR-007).",
         "filters": [], "filter_ds": None,
         "charts": [
             chart("Succès GX moyen (%)", "dq_results", "big_number_total",
                   metrics=[m("AVG(success_pct)", "% lignes valides")], width=3),
             chart("Lots bloqués par le contrôle qualité", "dq_results", "big_number_total",
                   metrics=[m("SUM(CASE WHEN blocking_failed THEN 1 ELSE 0 END)", "lots bloqués")], width=3),
             chart("Lignes en quarantaine", "quarantine_by_reason", "big_number_total",
                   metrics=[m("SUM(rows_quarantined)", "lignes")], width=3),
             chart("Réconciliations en FAIL", "reconciliation_audit", "big_number_total",
                   metrics=[m("SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END)", "FAIL")], width=3),
             chart("Taux de succès GX par lot", "dq_results", "echarts_timeseries_line",
                   metrics=[m("AVG(success_pct)", "% lignes valides")], groupby=["run_kind"], x="run_ts",
                   grain="PT1H", width=6),
             chart("Quarantaine par motif", "quarantine_by_reason", "echarts_timeseries_bar",
                   metrics=[m("SUM(rows_quarantined)", "lignes")], x="reason", width=6,
                   extra={"orientation": "horizontal"}),
             chart("Écart relatif vitesse vs batch par heure", "reconciliation_audit", "echarts_timeseries_bar",
                   metrics=[m("MAX(rel_diff) * 100", "écart (%)")], groupby=["metric"], x="window_start",
                   grain="PT1H", width=6),
             chart("Statut des réconciliations", "reconciliation_audit", "pie",
                   metrics=[m("COUNT(*)", "contrôles")], groupby=["status"], width=6),
             chart("Audit de réconciliation", "reconciliation_audit", "table",
                   columns=["run_ts", "window_start", "metric", "speed_value", "batch_value", "rel_diff", "status",
                            "note"], order=("run_ts", False), limit=200, width=6, height=60),
             chart("Résultats des contrôles qualité", "dq_results", "table",
                   columns=["run_ts", "suite", "layer", "run_kind", "checked_rows", "failed_rows", "success_pct",
                            "blocking_failed", "failed_expectations"], order=("run_ts", False), limit=200,
                   width=6, height=60),
         ]},
    ]


# ---------------------------------------------------------------- API client
class Superset:
    def __init__(self, url: str, password: str):
        self.url, self.s = url.rstrip("/"), requests.Session()
        r = self.s.post(f"{self.url}/api/v1/security/login",
                        json={"username": "admin", "password": password, "provider": "db", "refresh": True})
        r.raise_for_status()
        self.s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        csrf = self.s.get(f"{self.url}/api/v1/security/csrf_token/").json()["result"]
        self.s.headers.update({"X-CSRFToken": csrf, "Referer": self.url})

    def call(self, method: str, path: str, **kw):
        r = self.s.request(method, f"{self.url}/api/v1/{path}", **kw)
        if r.status_code >= 400:
            raise RuntimeError(f"{method} {path} -> {r.status_code}: {r.text[:400]}")
        return r.json() if r.content and r.headers.get("content-type", "").startswith("application/json") else r

    def find(self, kind: str, col: str, opr: str, value) -> list[dict]:
        q = json.dumps({"filters": [{"col": col, "opr": opr, "value": value}], "page_size": 100})
        return self.call("GET", f"{kind}/", params={"q": q})["result"]


def rison_ids(ids: list[int]) -> str:
    return "!(" + ",".join(str(i) for i in ids) + ")"


def cleanup(api: Superset) -> None:
    for kind, col, opr, val in (("dashboard", "dashboard_title", "sw", "StraitWatch"),
                                ("chart", "slice_name", "sw", PREFIX.strip())):
        ids = [o["id"] for o in api.find(kind, col, opr, val)]
        if ids:
            api.call("DELETE", f"{kind}/", params={"q": rison_ids(ids)})
    for db in api.find("database", "database_name", "eq", DB_NAME):
        ids = [d["id"] for d in api.find("dataset", "database", "rel_o_m", db["id"])]
        if ids:
            api.call("DELETE", "dataset/", params={"q": rison_ids(ids)})
        api.call("DELETE", f"database/{db['id']}")


def build(api: Superset) -> dict:
    cleanup(api)
    extra = json.dumps({"engine_params": {"connect_args": {"auth": "CUSTOM"}}, "allows_virtual_table_explore": True,
                        "metadata_params": {}, "schemas_allowed_for_file_upload": []})
    from urllib.parse import quote

    secret = (ROOT / "secrets" / "thrift_superset_password").read_text(encoding="utf-8").strip()
    # stored encrypted by Superset; the export masks it
    uri = SQLA_URI.replace(f"{SQLA_USER}@", f"{SQLA_USER}:{quote(secret, safe='')}@")
    api.call("POST", "database/test_connection/", json={"sqlalchemy_uri": uri, "extra": extra,
                                                         "database_name": DB_NAME})
    db_id = api.call("POST", "database/", json={"database_name": DB_NAME, "sqlalchemy_uri": uri,
                                                "extra": extra, "expose_in_sqllab": True,
                                                "allow_run_async": False})["id"]
    print("database", db_id)
    ds: dict[str, int] = {}
    for t in PHYSICAL:
        ds[t] = api.call("POST", "dataset/", json={"database": db_id, "schema": "gold", "table_name": t})["id"]
    for t in SILVER_PSEUDONYMOUS:
        ds[f"silver.{t}"] = api.call("POST", "dataset/", json={"database": db_id, "schema": "silver",
                                                                "table_name": t})["id"]
    for name, sql in VIRTUAL.items():
        ds[name] = api.call("POST", "dataset/", json={"database": db_id, "schema": "silver", "table_name": name,
                                                       "sql": sql})["id"]
    print("datasets", len(ds))

    created = []
    for d in dashboards():
        dash_id = api.call("POST", "dashboard/", json={"dashboard_title": d["title"], "slug": d["slug"],
                                                       "published": True})["id"]
        chart_ids = []
        for c in d["charts"]:
            dsid = ds[c["ds"]]
            params = params_of(c, dsid)
            qc = {"datasource": {"id": dsid, "type": "table"}, "force": False, "queries": [query_of(c)],
                  "form_data": params, "result_format": "json", "result_type": "full"}
            cid = api.call("POST", "chart/", json={"slice_name": c["name"], "viz_type": c["viz"],
                                                   "datasource_id": dsid, "datasource_type": "table",
                                                   "params": json.dumps(params), "query_context": json.dumps(qc),
                                                   "dashboards": [dash_id]})["id"]
            chart_ids.append((cid, c))
        api.call("PUT", f"dashboard/{dash_id}", json={
            "position_json": json.dumps(layout(d, chart_ids)),
            "json_metadata": json.dumps(metadata(d, chart_ids, ds))})
        created.append((dash_id, d["title"], len(chart_ids)))
        print("dashboard", dash_id, d["title"], len(chart_ids), "charts")
    return {"db": db_id, "datasets": ds, "dashboards": created}


def layout(d: dict, chart_ids: list) -> dict:
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": d["title"]}}}
    rows: list[list] = [[("MARKDOWN-intro", 12, 18, None)]]
    cur, used = [], 0
    for cid, c in chart_ids:
        if used + c["width"] > 12:
            rows.append(cur)
            cur, used = [], 0
        cur.append((f"CHART-{cid}", c["width"], c["height"], (cid, c)))
        used += c["width"]
    if cur:
        rows.append(cur)
    for i, row in enumerate(rows):
        rid = f"ROW-{i}"
        pos["GRID_ID"]["children"].append(rid)
        pos[rid] = {"type": "ROW", "id": rid, "children": [x[0] for x in row], "parents": ["ROOT_ID", "GRID_ID"],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for key, w, h, payload in row:
            if payload is None:
                pos[key] = {"type": "MARKDOWN", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                            "meta": {"width": w, "height": h, "code": d["intro"]}}
            else:
                cid, c = payload
                pos[key] = {"type": "CHART", "id": key, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                            "meta": {"width": w, "height": h, "chartId": cid, "sliceName": c["name"]}}
    return pos


def metadata(d: dict, chart_ids: list, ds: dict) -> dict:
    nf = []
    if d["filters"]:
        target_ds = d["filter_ds"]
        # the filter only applies to charts built on the same dataset (other datasets lack the column)
        excluded = [cid for cid, c in chart_ids if c["ds"] != target_ds]
        for col, label in d["filters"]:
            nf.append({"id": f"NATIVE_FILTER-{d['slug']}-{col}", "name": label, "filterType": "filter_select",
                       "type": "NATIVE_FILTER", "description": "",
                       "targets": [{"datasetId": ds[target_ds], "column": {"name": col}}],
                       "controlValues": {"enableEmptyFilter": False, "multiSelect": True,
                                         "searchAllOptions": False, "inverseSelection": False,
                                         "defaultToFirstItem": False},
                       "defaultDataMask": {"extraFormData": {}, "filterState": {}, "ownState": {}},
                       "cascadeParentIds": [], "scope": {"rootPath": ["ROOT_ID"], "excluded": excluded},
                       "chartsInScope": [cid for cid, _ in chart_ids if cid not in excluded]})
    return {"native_filter_configuration": nf, "color_scheme": "supersetColors", "refresh_frequency": 0,
            "timed_refresh_immune_slices": [], "expanded_slices": {}, "label_colors": {},
            "cross_filters_enabled": True, "default_filters": "{}", "chart_configuration": {}}


def verify(api: Superset) -> bool:
    ok = True
    dashes = api.find("dashboard", "dashboard_title", "sw", "StraitWatch")
    print(f"dashboards found: {len(dashes)}")
    for dsh in sorted(dashes, key=lambda x: x["dashboard_title"]):
        charts = api.call("GET", f"dashboard/{dsh['id']}/charts")["result"]
        print(f"- {dsh['dashboard_title']} ({len(charts)} charts)")
        for ch in charts:
            r = api.s.get(f"{api.url}/api/v1/chart/{ch['id']}/data/")
            if r.status_code != 200:
                ok = False
                print(f"    FAIL {ch['slice_name']}: HTTP {r.status_code} {r.text[:200]}")
                continue
            res = r.json()["result"][0]
            rows = res.get("rowcount", 0)
            ok &= rows > 0
            print(f"    {'ok  ' if rows else 'EMPTY'} {rows:>5} rows  {ch['slice_name'].removeprefix(PREFIX)}")
    return ok and len(dashes) == 4


def export(api: Superset) -> None:
    ids = [d["id"] for d in api.find("dashboard", "dashboard_title", "sw", "StraitWatch")]
    r = api.s.get(f"{api.url}/api/v1/dashboard/export/", params={"q": rison_ids(ids)})
    r.raise_for_status()
    ASSETS.parent.mkdir(parents=True, exist_ok=True)
    ASSETS.write_bytes(r.content)
    print(f"exported {len(ids)} dashboards -> {ASSETS.relative_to(ROOT)} ({len(r.content)} bytes)")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8088")
    ap.add_argument("--verify-only", action="store_true")
    a = ap.parse_args()
    pw = (ROOT / "secrets" / "superset_admin_password").read_text(encoding="utf-8").strip()
    api = Superset(a.url, pw)
    if not a.verify_only:
        build(api)
    ok = verify(api)
    if ok and not a.verify_only:
        export(api)
    print("VERIFY", "OK" if ok else "FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
