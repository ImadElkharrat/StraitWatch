"""T9.2 — negative (and positive) access tests of the access matrix. Writes docs/evidence/security_tests.md.

Each test logs in AS the role and tries the action; PASS = the outcome expected by the matrix.
Run: python tools/security_tests.py [--only pg|superset|grafana|airflow]
"""
from __future__ import annotations

import argparse
import json
import secrets
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
RESULTS: list[tuple] = []


def pw(name: str) -> str:
    return (ROOT / "secrets" / name).read_text(encoding="utf-8").strip()


def record(tool, who, action, expected, got, detail=""):
    RESULTS.append((tool, who, action, expected, got, "PASS" if expected == got else "FAIL", detail))
    print(f"{'PASS' if expected == got else 'FAIL'} {tool:8} {who:14} {action:62} expected={expected:7} got={got}")


# ---------------------------------------------------------------- PostgreSQL
def pg() -> None:
    cases = [
        ("analyst", "user_analyst_password", "SELECT count(*) FROM rt.vessel_last_position", "ALLOW"),
        ("analyst", "user_analyst_password", "SELECT count(*) FROM vault.vessel_identity", "DENY"),
        ("analyst", "user_analyst_password", "DELETE FROM rt.kpi_minute WHERE false", "DENY"),
        ("data_engineer", "user_data_engineer_password", "SELECT count(*) FROM ops.alerts", "ALLOW"),
        ("data_engineer", "user_data_engineer_password", "SELECT count(*) FROM vault.vessel_identity", "DENY"),
        ("dpo_auditor", "user_dpo_auditor_password", "SELECT count(*) FROM vault.vessel_identity", "ALLOW"),
        ("dpo_auditor", "user_dpo_auditor_password", "SELECT count(*) FROM ops.erasure_audit", "ALLOW"),
        ("dpo_auditor", "user_dpo_auditor_password", "DELETE FROM vault.vessel_identity WHERE false", "DENY"),
        ("svc_grafana_ro", "grafana_db_password", "SELECT count(*) FROM vault.vessel_identity", "DENY"),
        ("svc_grafana_ro", "grafana_db_password", "INSERT INTO ops.alerts(source,severity,message) "
                                                  "VALUES ('t','t','t')", "DENY"),
    ]
    for user, secret, sql, expected in cases:
        r = subprocess.run(["docker", "exec", "-e", f"PGPASSWORD={pw(secret)}", "pg-meta", "psql", "-h", "localhost",
                            "-U", user, "-d", "serving", "-Atc", sql], capture_output=True, text=True)
        out = (r.stdout + r.stderr).strip()
        got = "DENY" if "permission denied" in out else ("ALLOW" if r.returncode == 0 else "ERROR")
        record("postgres", user, sql[:62], expected, got, out.splitlines()[0][:120] if out else "")


# ---------------------------------------------------------------- Superset
def superset(url: str) -> None:
    sys.path.insert(0, str(ROOT / "tools"))
    from superset_assets import DB_NAME

    admin = requests.Session()
    tok = admin.post(f"{url}/api/v1/security/login", json={"username": "admin", "password":
                     pw("superset_admin_password"), "provider": "db"}).json()["access_token"]
    admin.headers["Authorization"] = f"Bearer {tok}"
    q = json.dumps({"filters": [{"col": "database_name", "opr": "eq", "value": DB_NAME}]})
    db_id = admin.get(f"{url}/api/v1/database/", params={"q": q}).json()["result"][0]["id"]
    q = json.dumps({"filters": [{"col": "dashboard_title", "opr": "sw", "value": "StraitWatch"}]})
    dashes = {d["slug"]: d["id"] for d in admin.get(f"{url}/api/v1/dashboard/", params={"q": q}).json()["result"]}
    charts = {slug: [c["id"] for c in admin.get(f"{url}/api/v1/dashboard/{i}/charts").json()["result"]]
              for slug, i in dashes.items()}

    def login(user: str) -> requests.Session:
        s = requests.Session()
        r = s.post(f"{url}/api/v1/security/login", json={"username": user, "password": pw(f"user_{user}_password"),
                                                         "provider": "db"})
        r.raise_for_status()
        s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        csrf = s.get(f"{url}/api/v1/security/csrf_token/").json()["result"]
        s.headers.update({"X-CSRFToken": csrf, "Referer": url})
        return s

    def visible(s) -> list[str]:
        r = s.get(f"{url}/api/v1/dashboard/", params={"q": json.dumps({"page_size": 100})})
        return sorted(d["slug"] for d in r.json().get("result", []) if d.get("slug"))

    def chart(s, slug: str, i: int = 0) -> tuple[str, str]:
        """Chart data requested FROM its dashboard (as the UI does): DASHBOARD_RBAC grants it to the dashboard roles."""
        cid = charts[slug][i]
        qc = json.loads(admin.get(f"{url}/api/v1/chart/{cid}").json()["result"]["query_context"])
        qc["form_data"].update(dashboardId=dashes[slug], slice_id=cid)
        r = s.post(f"{url}/api/v1/chart/data", json=qc)
        if r.status_code == 200:
            return "ALLOW", f"{r.json()['result'][0]['rowcount']} rows"
        return "DENY", f"HTTP {r.status_code}"

    def sql(s, query) -> tuple[str, str]:
        r = s.post(f"{url}/api/v1/sqllab/execute/", json={"database_id": db_id, "sql": query, "schema": "gold",
                                                           "runAsync": False, "client_id": secrets.token_hex(5),
                                                           "tab": "security-test"})
        if r.status_code == 200 and r.json().get("status") == "success":
            return "ALLOW", f"{len(r.json().get('data', []))} rows"
        return "DENY", f"HTTP {r.status_code} {r.text[:110]}"

    v = login("viewer")
    record("superset", "viewer", "dashboards visibles", "sw-executive", ",".join(visible(v)))
    record("superset", "viewer", "données d'un graphique du tableau exécutif", "ALLOW", *chart(v, "sw-executive"))
    record("superset", "viewer", "données d'un graphique Anomalies", "DENY", *chart(v, "sw-anomalies"))
    record("superset", "viewer", "SQL Lab : SELECT gold.cube_traffic", "DENY",
           *sql(v, "SELECT count(*) FROM gold.cube_traffic"))
    a = login("analyst")
    record("superset", "analyst", "dashboards visibles", "sw-anomalies,sw-executive,sw-ml,sw-quality",
           ",".join(visible(a)))
    for q, exp in (("SELECT count(*) FROM gold.cube_traffic", "ALLOW"),
                   ("SELECT count(*) FROM silver.ais_position", "ALLOW"),
                   ("SELECT count(*) FROM silver.ais_quarantine", "DENY"),
                   ("SELECT count(*) FROM bronze.ais_raw", "DENY")):
        record("superset", "analyst", f"SQL Lab : {q.split('FROM ')[1]}", exp, *sql(a, q))
    record("superset", "dpo_auditor", "données d'un graphique Qualité", "ALLOW", *chart(login("dpo_auditor"),
                                                                                       "sw-quality"))
    d = login("dpo_auditor")
    record("superset", "dpo_auditor", "dashboards visibles", "sw-quality", ",".join(visible(d)))
    record("superset", "dpo_auditor", "SQL Lab : SELECT gold.cube_traffic", "DENY",
           *sql(d, "SELECT count(*) FROM gold.cube_traffic"))
    e = login("data_engineer")
    record("superset", "data_engineer", "SQL Lab : SELECT bronze.ais_raw", "ALLOW",
           *sql(e, "SELECT count(*) FROM bronze.ais_raw"))


# ---------------------------------------------------------------- Grafana
def grafana(url: str) -> None:
    def sess(user: str) -> requests.Session:
        s = requests.Session()
        s.auth = (user, pw(f"user_{user}_password"))
        return s

    def dash(s, uid) -> str:
        return "ALLOW" if s.get(f"{url}/api/dashboards/uid/{uid}").status_code == 200 else "DENY"

    def visible(s) -> str:
        return ",".join(sorted(d["uid"] for d in s.get(f"{url}/api/search", params={"type": "dash-db"}).json()))

    def create(s, folder_uid) -> tuple[str, str]:
        body = {"dashboard": {"title": f"security-test-{secrets.token_hex(3)}", "panels": []},
                "folderUid": folder_uid, "overwrite": False}
        r = s.post(f"{url}/api/dashboards/db", json=body)
        if r.status_code == 200:
            s.delete(f"{url}/api/dashboards/uid/{r.json()['uid']}")       # clean up the test dashboard
            return "ALLOW", "created then deleted"
        return "DENY", f"HTTP {r.status_code}"

    adm = requests.Session()
    adm.auth = ("admin", pw("grafana_admin_password"))
    ws = next(f["uid"] for f in adm.get(f"{url}/api/folders").json() if f["title"] == "Analyst workspace")
    v, a, d, e = sess("viewer"), sess("analyst"), sess("dpo_auditor"), sess("data_engineer")
    record("grafana", "viewer", "tableaux de bord visibles", "sw-live-ops", visible(v))
    record("grafana", "viewer", "ouvrir Santé de la plateforme", "DENY", dash(v, "sw-platform-health"))
    record("grafana", "viewer", "créer un tableau de bord (dossier Live)", "DENY", *create(v, "sw-live"))
    r = v.post(f"{url}/api/datasources", json={"name": "x", "type": "prometheus", "url": "http://x", "access": "proxy"})
    record("grafana", "viewer", "créer une source de données", "DENY", "ALLOW" if r.status_code == 200 else "DENY",
           f"HTTP {r.status_code}")
    record("grafana", "analyst", "créer un tableau dans Analyst workspace", "ALLOW", *create(a, ws))
    record("grafana", "analyst", "créer un tableau dans le dossier Live", "DENY", *create(a, "sw-live"))
    record("grafana", "analyst", "ouvrir Santé de la plateforme", "DENY", dash(a, "sw-platform-health"))
    record("grafana", "dpo_auditor", "ouvrir Santé de la plateforme", "ALLOW", dash(d, "sw-platform-health"))
    record("grafana", "dpo_auditor", "créer un tableau (dossier Plateforme)", "DENY", *create(d, "sw-platform"))
    record("grafana", "data_engineer", "ouvrir Santé de la plateforme", "ALLOW", dash(e, "sw-platform-health"))


# ---------------------------------------------------------------- Airflow
def airflow(url: str) -> None:
    users = json.loads((ROOT / "secrets" / "airflow_auth" / "passwords.json").read_text(encoding="utf-8"))

    def sess(user: str) -> requests.Session:
        s = requests.Session()
        r = s.post(f"{url}/auth/token", json={"username": user, "password": users[user]})
        r.raise_for_status()
        s.headers["Authorization"] = f"Bearer {r.json()['access_token']}"
        return s

    def code(r) -> str:
        return "ALLOW" if r.status_code in (200, 201, 204) else "DENY"

    for user, can_write in (("analyst", False), ("dpo_auditor", False), ("data_engineer", True)):
        s = sess(user)
        record("airflow", user, "lire les DAG (GET /api/v2/dags)", "ALLOW", code(s.get(f"{url}/api/v2/dags")))
        r = s.post(f"{url}/api/v2/dags/straitwatch_governance_daily/dagRuns",
                   json={"logical_date": None, "conf": {"dry_run": True}, "note": "security test"})
        if r.status_code in (200, 201):   # admin only: do not leave a run behind
            run_id = r.json()["dag_run_id"]
            s.patch(f"{url}/api/v2/dags/straitwatch_governance_daily/dagRuns/{run_id}", json={"state": "failed"})
            s.delete(f"{url}/api/v2/dags/straitwatch_governance_daily/dagRuns/{run_id}")
        record("airflow", user, "déclencher le DAG de gouvernance", "ALLOW" if can_write else "DENY", code(r),
               f"HTTP {r.status_code}")
        key = f"security_test_{secrets.token_hex(3)}"
        r = s.post(f"{url}/api/v2/variables", json={"key": key, "value": "x"})
        if r.status_code in (200, 201):
            s.delete(f"{url}/api/v2/variables/{key}")
        record("airflow", user, "créer une variable", "ALLOW" if can_write else "DENY", code(r),
               f"HTTP {r.status_code}")
    r = requests.post(f"{url}/auth/token", json={"username": "viewer", "password": pw("user_viewer_password")})
    record("airflow", "viewer", "se connecter à Airflow", "DENY", "ALLOW" if r.status_code in (200, 201) else "DENY",
           f"HTTP {r.status_code}")


# ---------------------------------------------------------------- Spark Thrift Server (CUSTOM auth)
THRIFT_PROBE = """
import sys
from pyhive import hive
user, pwfile, auth = sys.argv[1], sys.argv[2], sys.argv[3]
pw = open(pwfile).read().strip() if pwfile.startswith('/') else pwfile
try:
    kw = {"username": user, "auth": auth}
    if auth == "CUSTOM":
        kw["password"] = pw
    c = hive.connect(host="spark-thrift", port=10000, **kw).cursor()
    c.execute("SELECT count(*) FROM gold.congestion_hourly")
    c.fetchall()
    print("ALLOW")
except Exception as e:
    print("DENY", type(e).__name__)
"""


def thrift() -> None:
    """Probes from the Superset container (the real BI client, same driver) and beeline in spark-thrift."""
    def probe(user: str, pwfile: str, auth: str = "CUSTOM") -> tuple[str, str]:
        # the probe arguments (incl. a password) go through stdin, never on a command line
        argv = f"import sys; sys.argv = ['probe', {user!r}, {pwfile!r}, {auth!r}]\n"
        r = subprocess.run(["docker", "exec", "-i", "superset", "python", "-"], input=argv + THRIFT_PROBE,
                           capture_output=True, text=True, timeout=120)
        out = (r.stdout.strip().splitlines() or ["DENY no output"])[-1]
        return out.split()[0], out

    got, det = probe("svc_superset", "/run/secrets/thrift_superset_password")
    record("thrift", "svc_superset", "requête Gold avec le compte de service Superset", "ALLOW", got, det)
    got, det = probe("svc_superset", f"wrong-{secrets.token_hex(4)}")
    record("thrift", "svc_superset", "même compte, mauvais mot de passe", "DENY", got, det)
    got, det = probe("hive", "x", "NOSASL")
    record("thrift", "anonyme", "connexion sans authentification (NOSASL, ancien mode)", "DENY", got, det)
    got, det = probe("analyst", pw("user_analyst_password"))
    record("thrift", "analyst", "accès direct au Thrift Server (pas de compte : passe par Superset)", "DENY", got, det)
    r = subprocess.run(["docker", "exec", "spark-thrift", "/opt/spark/bin/beeline", "-u",
                        "jdbc:hive2://localhost:10000/default", "-n", "data_engineer", "-w",
                        "/run/secrets/user_data_engineer_password", "--silent=true", "-e", "SHOW DATABASES"],
                       capture_output=True, text=True, timeout=120)
    ok = r.returncode == 0 and "gold" in r.stdout
    record("thrift", "data_engineer", "beeline (enregistrement du catalogue)", "ALLOW", "ALLOW" if ok else "DENY",
           f"rc={r.returncode}")
    port = subprocess.run(["docker", "port", "spark-thrift", "10000"], capture_output=True, text=True).stdout.strip()
    record("thrift", "réseau", "port 10000 publié uniquement sur 127.0.0.1", "ALLOW",
           "ALLOW" if port and all(x.startswith("127.0.0.1:") for x in port.splitlines()) else "DENY", port)


# ---------------------------------------------------------------- Kafka (SASL/PLAIN + ACLs)
KAFKA_PROBE = r"""
set -u
U="$1"; P="$2"; OP="$3"; T="$4"
F=/tmp/probe_$$.properties
if [ "$U" = "-" ]; then : > "$F"; else
  M=org.apache.kafka.common.security.plain.PlainLoginModule
  printf 'security.protocol=SASL_PLAINTEXT\nsasl.mechanism=PLAIN\n' > "$F"
  printf 'sasl.jaas.config=%s required username="%s" password="%s";\n' "$M" "$U" "$P" >> "$F"; fi
B=/opt/kafka/bin
case "$OP" in
  read)  OUT=$(timeout 40 $B/kafka-console-consumer.sh --bootstrap-server localhost:9092 --consumer.config "$F" \
           --topic "$T" --group "spark-kafka-security-test-$$" --from-beginning --max-messages 1 \
           --timeout-ms 15000 2>&1 >/dev/null) ;;
  write) OUT=$(echo '{"security_test":true}' | timeout 40 $B/kafka-console-producer.sh \
           --bootstrap-server localhost:9092 \
           --producer.config "$F" --topic "$T" --producer-property max.block.ms=10000 \
           --producer-property delivery.timeout.ms=15000 --producer-property request.timeout.ms=10000 2>&1) ;;
  meta)  OUT=$(timeout 30 $B/kafka-topics.sh --bootstrap-server localhost:9092 --command-config "$F" --list 2>&1) ;;
esac
RC=$?
rm -f "$F"
BAD="AuthorizationException|Authentication|not authorized|TimeoutException|disconnected|ERROR"
if [ $RC -ne 0 ] || echo "$OUT" | grep -qiE "$BAD"; then
  echo "DENY $(echo "$OUT" | grep -oE '[A-Za-z]+(Authorization|Authentication|Timeout)Exception' | head -1)"
else echo "ALLOW"; fi
"""


def kafka() -> None:
    """Each probe authenticates AS the principal inside the broker container. Writes only go to ais.dlq."""
    def probe(user: str, password: str, op: str, topic: str = "") -> tuple[str, str]:
        import shlex  # credentials go through stdin, never on a command line (docker / ps)

        args = " ".join(shlex.quote(x) for x in (user, password, op, topic or "-"))
        script = f"set -- {args}\n" + KAFKA_PROBE
        r = subprocess.run(["docker", "exec", "-i", "kafka", "bash", "-s"], input=script.encode("utf-8"),
                           capture_output=True, timeout=180)
        lines = r.stdout.decode("utf-8", errors="replace").strip().splitlines()
        if r.returncode or not lines:
            return "ERROR", f"Kafka probe did not report an outcome (exit {r.returncode})"
        return lines[-1].split()[0], lines[-1]

    cases = [
        ("spark", "kafka_spark_password", "read", "ais.raw", "ALLOW", "lire ais.raw (Bronze)"),
        ("spark", "kafka_spark_password", "write", "ais.dlq", "DENY", "écrire dans un topic"),
        ("nifi", "kafka_nifi_password", "write", "ais.dlq", "ALLOW", "écrire ais.dlq (producteur)"),
        ("nifi", "kafka_nifi_password", "read", "ais.raw", "DENY", "lire ais.raw"),
        ("tools", "kafka_tools_password", "read", "portops.public.vessel_registry", "DENY",
         "lire le CDC (données personnelles)"),
        ("tools", "kafka_tools_password", "write", "ais.dlq", "DENY", "écrire hors ais.raw"),
        ("connect", "kafka_connect_password", "read", "ais.raw", "DENY", "lire ais.raw"),
    ]
    for user, secret, op, topic, exp, label in cases:
        got, det = probe(user, pw(secret), op, topic)
        record("kafka", user, label, exp, got, det)
    got, det = probe("spark", f"wrong-{secrets.token_hex(4)}", "meta")
    record("kafka", "spark", "mauvais mot de passe", "DENY", got, det)
    got, det = probe("-", "-", "meta")
    record("kafka", "anonyme", "connexion sans authentification (PLAINTEXT)", "DENY", got, det)


def write_evidence() -> Path:
    out = ROOT / "docs" / "evidence" / "security_tests.md"
    ok = sum(r[5] == "PASS" for r in RESULTS)
    lines = ["# Tests d'accès (T9.2)\n",
             f"Exécutés le {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC par `tools/security_tests.py` : "
             f"**{ok}/{len(RESULTS)} PASS**. Chaque test se connecte AVEC le rôle et tente l'action.\n",
             "| Résultat | Outil | Rôle | Action | Attendu | Obtenu | Détail |", "|---|---|---|---|---|---|---|"]
    for tool, who, action, exp, got, res, det in RESULTS:
        lines.append(f"| {res} | {tool} | {who} | {action} | {exp} | {got} | {det.replace('|', '/')} |")
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", choices=["pg", "superset", "thrift", "grafana", "airflow", "kafka"])
    a = ap.parse_args()
    for name, fn in (("pg", pg), ("superset", lambda: superset("http://localhost:8088")), ("thrift", thrift),
                     ("grafana", lambda: grafana("http://localhost:3000")),
                     ("airflow", lambda: airflow("http://localhost:8082")), ("kafka", kafka)):
        if a.only in (None, name):
            fn()
    p = write_evidence()
    bad = [r for r in RESULTS if r[5] != "PASS"]
    print(f"SECURITY {len(RESULTS) - len(bad)}/{len(RESULTS)} PASS -> {p.relative_to(ROOT)}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
