"""T2.1 / T2.2 / T2.5 — deploy the NiFi flows as code through the REST API (idempotent: tears down and rebuilds).

Process group "straitwatch" (bound to parameter context "straitwatch")
  ├─ controller services: Kafka3ConnectionService (kafka:9092), StandardSSLContextService (JVM cacerts)
  ├─ ais_live      ConnectWebSocket ─connected→ ReplaceText(subscription) → PutWebSocket
  │                                 ─text|binary message→ EvaluateJsonPath(mmsi) → UpdateAttribute(source=aisstream)
  │                                                → PublishKafka(ais.raw, key=mmsi) ─failure→ PublishKafka(ais.dlq)
  ├─ ais_replay    ListFile → FetchFile → CompressContent(gunzip) → SplitText(1 line) → ControlRate
  │                → EvaluateJsonPath(mmsi) → UpdateAttribute(source=replay) → PublishKafka(ais.raw)
  └─ weather_poll  InvokeHTTP(Open-Meteo marine, hourly) → SplitJson($.*) → EvaluateJsonPath(lat, lon)
                   → UpdateAttribute(grid_id) → PublishKafka(weather.marine.raw, key=grid_id)

Secrets: the aisstream key is referenced as ${AISSTREAM_API_KEY} (container env var, Expression Language), so the
exported flow definition (infra/nifi/flows/straitwatch.json) contains no secret.

Usage:
  python tools/nifi_deploy.py deploy [--no-start] [--replay-dir /data/sample --replay-speed 10]
  python tools/nifi_deploy.py start|stop [ais_live|ais_replay|weather_poll]
  python tools/nifi_deploy.py reset-replay          # clear ListFile state so the files are replayed again
  python tools/nifi_deploy.py export                # → infra/nifi/flows/straitwatch.json + parameters
  python tools/nifi_deploy.py teardown
"""
from __future__ import annotations

import argparse
import gzip
import json
import re
import subprocess
from datetime import datetime
from pathlib import Path

import yaml

from nifi_api import NiFi

ROOT = Path(__file__).resolve().parents[1]
PG_NAME = "straitwatch"
P = "org.apache.nifi.processors.standard."
TYPES = {
    "ConnectWebSocket": "org.apache.nifi.processors.websocket.ConnectWebSocket",
    "PutWebSocket": "org.apache.nifi.processors.websocket.PutWebSocket",
    "PublishKafka": "org.apache.nifi.kafka.processors.PublishKafka",
    "UpdateAttribute": "org.apache.nifi.processors.attributes.UpdateAttribute",
    **{t: P + t for t in ("ReplaceText", "EvaluateJsonPath", "ListFile", "FetchFile", "CompressContent", "SplitText",
                          "ControlRate", "InvokeHTTP", "SplitJson")},
}
AIS_TYPES = ["PositionReport", "StandardClassBPositionReport", "ExtendedClassBPositionReport",
             "ShipStaticData", "StaticDataReport"]
# Open-Meteo marine grid points across the Strait (lat, lon) — "Weather data by Open-Meteo.com" (CC BY 4.0)
WEATHER_POINTS = [(35.95, -5.75), (35.95, -5.50), (36.05, -5.35), (35.90, -5.30), (36.10, -5.95)]


# ------------------------------------------------------------------ builders
class Builder:
    def __init__(self, nifi: NiFi, pg_id: str):
        self.n, self.pg = nifi, pg_id
        self.x = 0

    def proc(self, name, type_, props=None, auto_terminate=(), schedule=None, y=0):
        comp = {"type": TYPES[type_], "name": name, "position": {"x": self.x, "y": y}}
        e = self.n.post(f"/process-groups/{self.pg}/processors", {"revision": {"version": 0}, "component": comp})
        cfg = {"properties": props or {}, "autoTerminatedRelationships": list(auto_terminate)}
        if schedule:
            cfg["schedulingPeriod"] = schedule
        e = self.n.put(f"/processors/{e['id']}", {"revision": NiFi.rev(e),
                                                  "component": {"id": e["id"], "config": cfg}})
        self.x += 420
        return e

    def connect(self, src, dst, rels):
        body = {"revision": {"version": 0}, "component": {
            "source": {"id": src["id"], "groupId": self.pg, "type": "PROCESSOR"},
            "destination": {"id": dst["id"], "groupId": self.pg, "type": "PROCESSOR"},
            "selectedRelationships": list(rels),
            "backPressureObjectThreshold": 20000, "backPressureDataSizeThreshold": "200 MB"}}
        return self.n.post(f"/process-groups/{self.pg}/connections", body)


def service(n: NiFi, pg_id: str, type_: str, name: str, props: dict) -> dict:
    e = n.post(f"/process-groups/{pg_id}/controller-services",
               {"revision": {"version": 0}, "component": {"type": type_, "name": name}})
    return n.put(f"/controller-services/{e['id']}",
                 {"revision": NiFi.rev(e), "component": {"id": e["id"], "properties": props}})


def child_pg(n: NiFi, parent: str, name: str, ctx_id: str, y: int) -> str:
    e = n.post(f"/process-groups/{parent}/process-groups",
               {"revision": {"version": 0}, "component": {"name": name, "position": {"x": 0, "y": y},
                                                          "parameterContext": {"id": ctx_id}}})
    return e["id"]


# ------------------------------------------------------------------ flows
def build_ais_live(n, pg, kafka_id, ssl_id):
    ws = service(n, pg, "org.apache.nifi.websocket.jetty.JettyWebSocketClient", "aisstream-ws-client", {
        "WebSocket URI": "#{ais_ws_uri}", "SSL Context Service": ssl_id, "Max Text Message Size": "256 kb",
        # aisstream handshakes can take > 10 s and it answers 429 to rapid reconnects → slow, single attempts
        "Connection Timeout": "30 sec", "Connection Attempt Count": "1", "Session Maintenance Interval": "60 sec",
        "Idle Timeout": "300 sec"})
    b = Builder(n, pg)
    conn = b.proc("ConnectWebSocket aisstream", "ConnectWebSocket", {
        "WebSocket Client Controller Service": ws["id"], "WebSocket Client Id": "aisstream"},
        auto_terminate=["disconnected", "failure", "success"])
    sub = b.proc("Build subscription", "ReplaceText", {
        "Replacement Strategy": "Always Replace", "Evaluation Mode": "Entire text",
        # key read from the container env var by Expression Language — never stored in the flow
        "Replacement Value": '{"APIKey":"${AISSTREAM_API_KEY}","BoundingBoxes":#{ais_bbox_json},'
                             '"FilterMessageTypes":#{ais_message_types_json}}'},
        auto_terminate=["failure"], y=-200)
    put = b.proc("Send subscription", "PutWebSocket", {}, auto_terminate=["success", "failure"], y=-200)
    b.x = 420
    ev = b.proc("Extract MMSI", "EvaluateJsonPath", {
        "Destination": "flowfile-attribute", "Return Type": "scalar", "mmsi": "$.MetaData.MMSI"}, y=200)
    tag = b.proc("Tag source=aisstream", "UpdateAttribute", {"source": "aisstream"}, y=200)
    pub = b.proc("PublishKafka ais.raw", "PublishKafka", {
        "Kafka Connection Service": kafka_id, "Topic Name": "ais.raw", "Kafka Key": "${mmsi}",
        "FlowFile Attribute Header Pattern": "^source$", "compression.type": "lz4",
        "Transactions Enabled": "false", "acks": "all"}, auto_terminate=["success"], y=200)
    dlq = b.proc("PublishKafka ais.dlq", "PublishKafka", {
        "Kafka Connection Service": kafka_id, "Topic Name": "ais.dlq", "Transactions Enabled": "false"},
        auto_terminate=["success", "failure"], y=400)
    b.connect(conn, sub, ["connected"])
    b.connect(sub, put, ["success"])
    b.connect(conn, ev, ["text message", "binary message"])  # aisstream sends JSON in BINARY frames
    b.connect(ev, tag, ["matched"])
    b.connect(ev, dlq, ["unmatched", "failure"])  # non-JSON / no MMSI → DLQ
    b.connect(tag, pub, ["success"])
    b.connect(pub, dlq, ["failure"])
    return ws["id"]


def build_ais_replay(n, pg, kafka_id):
    b = Builder(n, pg)
    lst = b.proc("ListFile recordings", "ListFile", {
        "Input Directory": "#{replay_dir}", "File Filter": "#{replay_file_filter}", "Recurse Subdirectories": "true",
        # the recorder keeps the current hour file open → only list files untouched for 2 minutes
        "Minimum File Age": "2 min"}, schedule="30 sec")
    fetch = b.proc("FetchFile", "FetchFile", {}, auto_terminate=["not.found", "permission.denied", "failure"])
    gun = b.proc("Gunzip", "CompressContent", {"Mode": "decompress", "Compression Format": "gzip"},
                 auto_terminate=["failure"])
    split = b.proc("Split lines", "SplitText", {"Line Split Count": "1", "Remove Trailing Newlines": "true"},
                   auto_terminate=["original", "failure"])
    rate = b.proc("ControlRate (speed factor)", "ControlRate", {
        "Rate Control Criteria": "flowfile count", "Maximum Rate": "#{replay_msgs_per_10s}",
        "Time Duration": "10 sec"}, auto_terminate=["failure"], y=200)
    ev = b.proc("Extract MMSI", "EvaluateJsonPath", {
        "Destination": "flowfile-attribute", "Return Type": "scalar", "mmsi": "$.MetaData.MMSI"}, y=200)
    tag = b.proc("Tag source=replay", "UpdateAttribute", {"source": "replay"}, y=200)
    pub = b.proc("PublishKafka ais.raw", "PublishKafka", {
        "Kafka Connection Service": kafka_id, "Topic Name": "ais.raw", "Kafka Key": "${mmsi}",
        "FlowFile Attribute Header Pattern": "^source$", "compression.type": "lz4",
        "Transactions Enabled": "false"}, auto_terminate=["success"], y=200)
    dlq = b.proc("PublishKafka ais.dlq", "PublishKafka", {
        "Kafka Connection Service": kafka_id, "Topic Name": "ais.dlq", "Transactions Enabled": "false"},
        auto_terminate=["success", "failure"], y=400)
    b.connect(lst, fetch, ["success"])
    b.connect(fetch, gun, ["success"])
    b.connect(gun, split, ["success"])
    b.connect(split, rate, ["splits"])
    b.connect(rate, ev, ["success"])
    b.connect(ev, tag, ["matched"])
    b.connect(ev, dlq, ["unmatched", "failure"])
    b.connect(tag, pub, ["success"])
    b.connect(pub, dlq, ["failure"])


def build_weather(n, pg, kafka_id, ssl_id):
    b = Builder(n, pg)
    http = b.proc("InvokeHTTP Open-Meteo marine", "InvokeHTTP", {
        "HTTP Method": "GET", "HTTP URL": "#{weather_url}", "SSL Context Service": ssl_id},
        auto_terminate=["Original", "Failure", "No Retry", "Retry"], schedule="#{weather_period}")
    split = b.proc("SplitJson per grid point", "SplitJson", {"JsonPath Expression": "$.*"},
                   auto_terminate=["original", "failure"])
    ev = b.proc("Extract lat/lon", "EvaluateJsonPath", {
        "Destination": "flowfile-attribute", "Return Type": "scalar",
        "lat": "$.latitude", "lon": "$.longitude"}, auto_terminate=["unmatched", "failure"])
    tag = b.proc("grid_id", "UpdateAttribute", {"grid_id": "${lat}_${lon}", "source": "open-meteo"}, y=200)
    pub = b.proc("PublishKafka weather.marine.raw", "PublishKafka", {
        "Kafka Connection Service": kafka_id, "Topic Name": "weather.marine.raw", "Kafka Key": "${grid_id}",
        "FlowFile Attribute Header Pattern": "^source$", "Transactions Enabled": "false"},
        auto_terminate=["success", "failure"], y=200)
    b.connect(http, split, ["Response"])
    b.connect(split, ev, ["split"])
    b.connect(ev, tag, ["matched"])
    b.connect(tag, pub, ["success"])


# ------------------------------------------------------------------ parameters
def replay_rate(replay_dir_host: Path, file_regex: str, speed: float) -> tuple[int, dict]:
    """Messages per 10 s so that the selected recordings replay `speed` times faster than recorded."""
    rx = re.compile(file_regex)
    n, t_min, t_max = 0, None, None
    for f in sorted(replay_dir_host.rglob("*")):
        if not (f.is_file() and rx.fullmatch(f.name)):
            continue
        try:
            with gzip.open(f, "rt", encoding="utf-8") as fh:
                for line in fh:
                    n += 1
                    m = re.search(r'"time_utc": ?"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)', line)
                    if m:
                        t = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
                        t_min, t_max = min(t_min or t, t), max(t_max or t, t)
        except (EOFError, OSError):
            continue
    span = (t_max - t_min).total_seconds() if t_min and t_max and t_max > t_min else 3600
    per10 = max(1, round(n / span * speed * 10))
    return per10, {"lines": n, "recorded_span_s": round(span), "speed": speed,
                   "expected_replay_s": round(n / per10 * 10)}


def parameters(args) -> dict:
    aoi = yaml.safe_load((ROOT / "config" / "aoi.yaml").read_text(encoding="utf-8"))
    bb = aoi["ingest_bbox"]
    host_dir = ROOT / "data" / Path(args.replay_dir).name  # /data/sample → ./data/sample
    per10, info = replay_rate(host_dir, args.replay_filter, args.replay_speed)
    java_home = subprocess.run(["docker", "exec", "nifi", "printenv", "JAVA_HOME"], capture_output=True,
                               text=True, check=True).stdout.strip()
    lats = ",".join(str(p[0]) for p in WEATHER_POINTS)
    lons = ",".join(str(p[1]) for p in WEATHER_POINTS)
    params = {
        "ais_ws_uri": "wss://stream.aisstream.io/v0/stream",
        "ais_bbox_json": json.dumps([[[bb["lat_min"], bb["lon_min"]], [bb["lat_max"], bb["lon_max"]]]]),
        "ais_message_types_json": json.dumps(AIS_TYPES),
        "replay_dir": args.replay_dir,
        "replay_file_filter": args.replay_filter,
        "replay_msgs_per_10s": str(per10),
        "java_cacerts": f"{java_home}/lib/security/cacerts",
        "weather_url": ("https://marine-api.open-meteo.com/v1/marine?latitude=" + lats + "&longitude=" + lons
                        + "&hourly=wave_height,wind_wave_height,swell_wave_height,wave_direction,wave_period"
                        + "&past_days=1&forecast_days=1&timezone=UTC"),
        "weather_period": args.weather_period,
    }
    print("replay:", info, "-> replay_msgs_per_10s =", per10)
    return params


# ------------------------------------------------------------------ lifecycle
def find_pg(n: NiFi, name: str, parent: str | None = None):
    parent = parent or n.root_id()
    for g in n.get(f"/process-groups/{parent}/process-groups")["processGroups"]:
        if g["component"]["name"] == name:
            return g
    return None


def set_state(n: NiFi, pg_id: str, state: str) -> None:
    n.put(f"/flow/process-groups/{pg_id}", {"id": pg_id, "state": state})


def services_state(n: NiFi, pg_id: str, state: str) -> None:
    n.put(f"/flow/process-groups/{pg_id}/controller-services", {"id": pg_id, "state": state})


def teardown(n: NiFi) -> None:
    g = find_pg(n, PG_NAME)
    if g:
        set_state(n, g["id"], "STOPPED")
        n.wait(lambda: n.get(f"/flow/process-groups/{g['id']}/status")["processGroupStatus"]["aggregateSnapshot"]
               ["activeThreadCount"] == 0, timeout=60)
        services_state(n, g["id"], "DISABLED")
        n.wait(lambda: all(c["component"]["state"] == "DISABLED" for c in
                           n.get(f"/flow/process-groups/{g['id']}/controller-services",
                                 params={"includeDescendantGroups": "true"})["controllerServices"]), timeout=60)
        # empty queues of every child group, then delete
        for cg in n.get(f"/process-groups/{g['id']}/process-groups")["processGroups"]:
            req = n.post(f"/process-groups/{cg['id']}/empty-all-connections-requests", {})
            rid = req["dropRequest"]["id"]
            n.wait(lambda rid=rid, cg=cg: n.get(f"/process-groups/{cg['id']}/empty-all-connections-requests/{rid}")
                   ["dropRequest"]["finished"], timeout=60)
            n.delete(f"/process-groups/{cg['id']}/empty-all-connections-requests/{rid}")
        g = n.get(f"/process-groups/{g['id']}")
        n.delete(f"/process-groups/{g['id']}", version=g["revision"]["version"])
        print("teardown: process group removed")
    for c in n.get("/flow/parameter-contexts")["parameterContexts"]:
        if c["component"]["name"] == PG_NAME:
            n.delete(f"/parameter-contexts/{c['id']}", version=c["revision"]["version"])


def deploy(n: NiFi, args) -> None:
    teardown(n)
    params = parameters(args)
    ctx = n.post("/parameter-contexts", {"revision": {"version": 0}, "component": {
        "name": PG_NAME, "description": "StraitWatch ingestion (no secrets: API key comes from env)",
        "parameters": [{"parameter": {"name": k, "value": v, "sensitive": False}} for k, v in params.items()]}})
    top = n.post(f"/process-groups/{n.root_id()}/process-groups", {"revision": {"version": 0}, "component": {
        "name": PG_NAME, "position": {"x": 0, "y": 0}, "parameterContext": {"id": ctx["id"]}}})["id"]
    kafka = service(n, top, "org.apache.nifi.kafka.service.Kafka3ConnectionService", "kafka", {
        "bootstrap.servers": "kafka:9092", "security.protocol": "SASL_PLAINTEXT", "sasl.mechanism": "PLAIN",
        # principal `nifi` (WRITE on ais.raw / ais.dlq / weather.marine.raw only); sensitive → never exported
        "sasl.username": "nifi",
        "sasl.password": (ROOT / "secrets" / "kafka_nifi_password").read_text(encoding="utf-8").strip()})
    ssl = service(n, top, "org.apache.nifi.ssl.StandardSSLContextService", "jvm-truststore", {
        "Truststore Filename": "#{java_cacerts}", "Truststore Password": "changeit", "Truststore Type": "PKCS12",
        "TLS Protocol": "TLSv1.2"})
    build_ais_live(n, child_pg(n, top, "ais_live", ctx["id"], 0), kafka["id"], ssl["id"])
    build_ais_replay(n, child_pg(n, top, "ais_replay", ctx["id"], 300), kafka["id"])
    build_weather(n, child_pg(n, top, "weather_poll", ctx["id"], 600), kafka["id"], ssl["id"])
    services_state(n, top, "ENABLED")
    ok = n.wait(lambda: all(c["component"]["state"] == "ENABLED" for c in
                            n.get(f"/flow/process-groups/{top}/controller-services",
                                  params={"includeDescendantGroups": "true"})["controllerServices"]), timeout=60)
    print("controller services enabled:", ok)
    invalid = [(p["component"]["name"], p["component"].get("validationErrors")) for p in all_processors(n, top)
               if p["component"]["validationStatus"] == "INVALID"]
    print("invalid processors:", invalid or "none")
    if not args.no_start:
        for name in args.start:
            set_state(n, find_pg(n, name, top)["id"], "RUNNING")
        print("started:", args.start)


def all_processors(n: NiFi, pg_id: str) -> list:
    out = list(n.get(f"/process-groups/{pg_id}/processors")["processors"])
    for cg in n.get(f"/process-groups/{pg_id}/process-groups")["processGroups"]:
        out += all_processors(n, cg["id"])
    return out


def export(n: NiFi) -> None:
    g = find_pg(n, PG_NAME)
    r = n.s.get(f"{n.base}/process-groups/{g['id']}/download", params={"includeReferencedServices": "true"},
                timeout=60)
    r.raise_for_status()
    out = ROOT / "infra" / "nifi" / "flows" / "straitwatch.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    text = r.text
    key_file = ROOT / ".env"
    for line in key_file.read_text(encoding="utf-8").splitlines() if key_file.exists() else []:
        if line.startswith("AISSTREAM_API_KEY=") and line.split("=", 1)[1].strip():
            assert line.split("=", 1)[1].strip() not in text, "secret found in flow export!"
    out.write_text(json.dumps(json.loads(text), indent=2), encoding="utf-8")
    ctx = [c for c in n.get("/flow/parameter-contexts")["parameterContexts"] if c["component"]["name"] == PG_NAME][0]
    pfile = ROOT / "infra" / "nifi" / "parameters" / "straitwatch.json"
    pfile.parent.mkdir(parents=True, exist_ok=True)
    pfile.write_text(json.dumps({p["parameter"]["name"]: p["parameter"]["value"]
                                 for p in ctx["component"]["parameters"]}, indent=2), encoding="utf-8")
    print("exported:", out.relative_to(ROOT), pfile.relative_to(ROOT))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["deploy", "start", "stop", "reset-replay", "export", "teardown"])
    ap.add_argument("groups", nargs="*", default=[])
    ap.add_argument("--replay-dir", default="/data/recordings")
    ap.add_argument("--replay-filter", default=r"ais_\d{8}T\d{2}\.ndjson\.gz")
    ap.add_argument("--replay-speed", type=float, default=10)
    ap.add_argument("--weather-period", default="1 hour")
    ap.add_argument("--no-start", action="store_true")
    ap.add_argument("--start", nargs="*", default=["ais_live", "weather_poll"])
    a = ap.parse_args()
    n = NiFi()
    if a.cmd == "deploy":
        deploy(n, a)
    elif a.cmd == "teardown":
        teardown(n)
    elif a.cmd == "export":
        export(n)
    else:
        top = find_pg(n, PG_NAME)["id"]
        for name in a.groups or ["ais_live", "ais_replay", "weather_poll"]:
            gid = find_pg(n, name, top)["id"]
            if a.cmd == "reset-replay":
                for p in n.get(f"/process-groups/{gid}/processors")["processors"]:
                    if p["component"]["type"].endswith("ListFile"):
                        n.post(f"/processors/{p['id']}/state/clear-requests", {})
                        print("ListFile state cleared")
            else:
                set_state(n, gid, "RUNNING" if a.cmd == "start" else "STOPPED")
                print(a.cmd, name)


if __name__ == "__main__":
    main()
