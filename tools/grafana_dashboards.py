"""T8.3 — generate the Grafana dashboards (JSON, provisioned as code) into infra/grafana/dashboards/.

  straitwatch_live_ops.json         live map, KPIs, traffic per zone, anomaly feed      (speed layer, schema rt)
  straitwatch_platform_health.json  heartbeat, data quality, reconciliation, alerts       (schema ops)
"Live" numbers use the EVENT-TIME clock (newest event in the table), like the rest of the project, so a replay
behaves like the live feed. Run: python tools/grafana_dashboards.py
"""
from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DS = {"type": "grafana-postgresql-datasource", "uid": "serving-pg"}


def target(sql: str, fmt: str = "table") -> list[dict]:
    return [{"refId": "A", "datasource": DS, "rawQuery": True, "editorMode": "code", "format": fmt, "rawSql": sql}]


def stat(pid, title, sql, x, y, w=6, h=4, unit="short", thresholds=None, decimals=0):
    steps = thresholds or [{"color": "green", "value": None}]
    return {"id": pid, "type": "stat", "title": title, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": target(sql),
            "fieldConfig": {"defaults": {"unit": unit, "decimals": decimals,
                                         "thresholds": {"mode": "absolute", "steps": steps}}, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "background", "graphMode": "none", "textMode": "value"}}


def table(pid, title, sql, x, y, w=12, h=8, overrides=None):
    return {"id": pid, "type": "table", "title": title, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": target(sql), "fieldConfig": {"defaults": {}, "overrides": overrides or []},
            "options": {"showHeader": True, "cellHeight": "sm"}}


def timeseries(pid, title, sql, x, y, w=12, h=8, unit="short", draw="line"):
    return {"id": pid, "type": "timeseries", "title": title, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": target(sql, "time_series"),
            "fieldConfig": {"defaults": {"unit": unit, "custom": {"drawStyle": draw, "lineWidth": 2,
                                                                   "fillOpacity": 10, "showPoints": "auto"}},
                            "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}}}


def dashboard(uid, title, panels, desc, time_from="now-7d"):
    return {"uid": uid, "title": title, "description": desc, "tags": ["straitwatch"], "timezone": "Africa/Casablanca",
            "schemaVersion": 39, "version": 1, "editable": False, "refresh": "10s",
            "time": {"from": time_from, "to": "now"}, "panels": panels}


STATUS_COLORS = [{"matcher": {"id": "byName", "options": "status"},
                  "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background"}},
                                 {"id": "mappings", "value": [{"type": "value", "options": {
                                     "OK": {"color": "green", "index": 0}, "WARN": {"color": "orange", "index": 1},
                                     "FAIL": {"color": "red", "index": 2}}}]}]}]
SEVERITY_COLORS = [{"matcher": {"id": "byName", "options": "severity"},
                    "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background"}},
                                   {"id": "mappings", "value": [{"type": "value", "options": {
                                       "critical": {"color": "red", "index": 0},
                                       "warning": {"color": "orange", "index": 1},
                                       "medium": {"color": "orange", "index": 2},
                                       "low": {"color": "yellow", "index": 3}}}]}]}]

GEOMAP = {
    "id": 4, "type": "geomap", "title": "Dernières positions (couche vitesse) — couleur = type de navire",
    "datasource": DS, "gridPos": {"x": 0, "y": 4, "w": 14, "h": 14},
    "targets": target("SELECT lat, lon, ship_type_group, zone_id, round(sog_kn::numeric, 1) AS sog_kn, event_ts "
                      "FROM rt.vessel_last_position WHERE lat IS NOT NULL"),
    "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}}, "overrides": []},
    "options": {"view": {"id": "coords", "lat": 35.98, "lon": -5.55, "zoom": 9},
                "controls": {"showZoom": True, "mouseWheelZoom": True},
                "basemap": {"type": "default", "name": "Basemap"},
                "layers": [{"type": "markers", "name": "Navires", "tooltip": True,
                            "location": {"mode": "coords", "latitude": "lat", "longitude": "lon"},
                            "config": {"showLegend": True,
                                       "style": {"size": {"fixed": 5}, "color": {"field": "ship_type_group"},
                                                 "opacity": 0.8}}}]}}

LIVE = dashboard("sw-live-ops", "StraitWatch — Opérations en direct", [
    stat(1, "Navires actifs (10 min, horloge événements)",
         "SELECT count(*) FROM rt.vessel_last_position "
         "WHERE event_ts > (SELECT max(event_ts) FROM rt.vessel_last_position) - interval '10 minutes'", 0, 0),
    stat(2, "Messages — dernière minute",
         "SELECT coalesce(sum(msgs), 0) FROM rt.kpi_minute "
         "WHERE minute_ts = (SELECT max(minute_ts) FROM rt.kpi_minute)",
         6, 0),
    stat(3, "Anomalies ouvertes (24 h)",
         "SELECT count(*) FROM rt.anomaly_feed WHERE status = 'OPEN' AND event_ts > "
         "(SELECT max(event_ts) FROM rt.anomaly_feed) - interval '24 hours'", 12, 0,
         thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}]),
    stat(5, "Dernière donnée reçue (UTC)",
         "SELECT max(minute_ts) AS derniere_minute FROM rt.kpi_minute", 18, 0, unit="dateTimeAsIso"),
    GEOMAP,
    table(6, "Flux d'anomalies (les plus récentes)",
          "SELECT event_ts, type, severity, vessel_token, round(lat::numeric, 4) AS lat, "
          "round(lon::numeric, 4) AS lon, "
          "details FROM rt.anomaly_feed ORDER BY event_ts DESC LIMIT 50", 14, 4, w=10, h=14,
          overrides=SEVERITY_COLORS),
    timeseries(7, "Messages par minute et par zone (couche vitesse)",
               "SELECT minute_ts AS time, zone_id AS metric, sum(msgs) AS value FROM rt.kpi_minute "
               "WHERE $__timeFilter(minute_ts) GROUP BY 1, 2 ORDER BY 1", 0, 18, w=24, h=8),
], "Couche vitesse : positions, KPI minute, anomalies (schéma serving.rt).")

HEALTH = dashboard("sw-platform-health", "StraitWatch — Santé de la plateforme", [
    stat(1, "Âge du heartbeat streaming (min)",
         "SELECT extract(epoch FROM (now() AT TIME ZONE 'utc' - max(updated_at))) / 60 FROM ops.pipeline_heartbeat",
         0, 0, unit="m", decimals=1,
         thresholds=[{"color": "green", "value": None}, {"color": "red", "value": 2}]),
    stat(2, "Qualité — succès du dernier lot (%)",
         "SELECT success_pct FROM ops.dq_results WHERE run_kind = 'stream' ORDER BY run_ts DESC LIMIT 1",
         6, 0, unit="percent", decimals=1,
         thresholds=[{"color": "red", "value": None}, {"color": "orange", "value": 95},
                     {"color": "green", "value": 99}]),
    stat(3, "Réconciliation — FAIL (24 h)",
         "SELECT count(*) FROM ops.reconciliation WHERE status = 'FAIL' "
         "AND run_ts > now() AT TIME ZONE 'utc' - interval '24 hours'", 12, 0,
         thresholds=[{"color": "green", "value": None}, {"color": "red", "value": 1}]),
    stat(4, "Alertes critiques (24 h)",
         "SELECT count(*) FROM ops.alerts WHERE severity = 'critical' "
         "AND created_at > now() AT TIME ZONE 'utc' - interval '24 hours'", 18, 0,
         thresholds=[{"color": "green", "value": None}, {"color": "red", "value": 1}]),
    timeseries(5, "Qualité : % de lignes acceptées par lot (GX)",
               "SELECT run_ts AS time, run_kind AS metric, success_pct AS value FROM ops.dq_results "
               "WHERE $__timeFilter(run_ts) ORDER BY 1", 0, 4, unit="percent", draw="points"),
    timeseries(6, "Écart vitesse vs batch par heure (%, messages)",
               "SELECT window_start AS time, 'écart messages' AS metric, rel_diff * 100 AS value "
               "FROM ops.reconciliation WHERE metric = 'msgs' AND $__timeFilter(window_start) ORDER BY 1",
               12, 4, unit="percent", draw="bars"),
    table(7, "Audit de réconciliation (OK / WARN / FAIL)",
          "SELECT window_start, metric, speed_value, batch_value, round(rel_diff::numeric, 4) AS rel_diff, status, "
          "note FROM ops.reconciliation ORDER BY run_ts DESC, window_start DESC LIMIT 60", 0, 12,
          overrides=STATUS_COLORS),
    table(8, "Alertes de la plateforme (Airflow, contrôles)",
          "SELECT created_at, source, severity, message, details FROM ops.alerts ORDER BY id DESC LIMIT 40",
          12, 12, overrides=SEVERITY_COLORS),
], "Heartbeat du streaming, qualité des données, réconciliation Lambda, alertes (schéma serving.ops).",
    time_from="now-30d")


def main() -> None:
    base = ROOT / "infra" / "grafana" / "dashboards"
    for sub, name, d in (("live", "straitwatch_live_ops.json", LIVE),
                         ("platform", "straitwatch_platform_health.json", HEALTH)):
        out = base / sub          # one folder per provider → per-folder permissions (T9.2)
        out.mkdir(parents=True, exist_ok=True)
        (out / name).write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")
        (base / name).unlink(missing_ok=True)
        print("written", f"{sub}/{name}", len(d["panels"]), "panels")


if __name__ == "__main__":
    main()
