"""T1.6 — generate local secrets into ./secrets (git-ignored). Existing files are never overwritten."""
from __future__ import annotations

import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NAMES = {
    "pepper": 32,               # pseudonymisation key (vessel_token / mmsi_token)
    "pg_ops_password": 24,      # PostgreSQL port-ops superuser
    "pg_meta_password": 24,     # PostgreSQL meta/serving superuser
    "debezium_password": 24,    # replication user for Debezium
    "nifi_password": 18,        # NiFi single-user login (>= 12 chars)
    "grafana_db_password": 24,  # svc_grafana_ro (read-only on serving.rt / serving.ops)
    "grafana_admin_password": 18,
    "superset_secret_key": 42,
    "superset_admin_password": 18,
    "superset_db_password": 24,  # svc_superset (metadata DB "superset")
    # WP9 T9.2 — demo users of the access matrix (one password per role, shared by Superset / Grafana / Airflow /
    # PostgreSQL logins of that role)
    "user_viewer_password": 16,
    "user_analyst_password": 16,
    "user_data_engineer_password": 16,
    "user_dpo_auditor_password": 16,
    # hardening — Spark Thrift Server service account used by Superset (data_engineer uses its role password)
    "thrift_superset_password": 24,
    # hardening — Kafka SASL/PLAIN principals (one per client, ACLs in infra/kafka/create_topics.sh)
    "kafka_admin_password": 24,     # broker inter-node + topic/ACL administration (super user)
    "kafka_connect_password": 24,   # Kafka Connect / Debezium
    "kafka_spark_password": 24,     # Spark streaming + batch readers
    "kafka_nifi_password": 24,      # NiFi producers
    "kafka_tools_password": 24,     # host tools (late-data injector)
}
KAFKA_USERS = ("admin", "connect", "spark", "nifi", "tools")
THRIFT_SALT = "straitwatch-thrift|"   # must match infra/spark/auth/FilePasswdAuthenticationProvider.java
THRIFT_ACCOUNTS = {"svc_superset": "thrift_superset_password", "data_engineer": "user_data_engineer_password"}


def main() -> None:
    d = ROOT / "secrets"
    d.mkdir(exist_ok=True)
    for name, n in NAMES.items():
        p = d / name
        if p.exists() and p.read_text().strip():
            print(f"keep     secrets/{name}")
            continue
        p.write_text(secrets.token_urlsafe(n), encoding="utf-8", newline="")
        print(f"created  secrets/{name}")
    # derived connection strings (WP7): built from pg_meta_password, never typed by hand
    pw = (d / "pg_meta_password").read_text().strip()
    derived = {"airflow_db_conn": f"postgresql+psycopg2://meta:{pw}@pg-meta:5432/airflow",
               "mlflow_db_uri": f"postgresql://meta:{pw}@pg-meta:5432/mlflow"}
    for name, value in derived.items():
        (d / name).write_text(value, encoding="utf-8", newline="")
        print(f"derived  secrets/{name}")
    # Thrift Server accounts: user:sha256(salt|user|password) — the server never sees a clear password at rest
    import hashlib
    lines = [f"{u}:{hashlib.sha256(f'{THRIFT_SALT}{u}|{(d / f).read_text().strip()}'.encode()).hexdigest()}"
             for u, f in THRIFT_ACCOUNTS.items()]
    (d / "thrift_users").write_text("\n".join(lines) + "\n", encoding="utf-8", newline="")
    print("derived  secrets/thrift_users")
    # Kafka broker JAAS (KafkaServer): its own credentials (admin) + the accepted principals
    kpw = {u: (d / f"kafka_{u}_password").read_text().strip() for u in KAFKA_USERS}
    users = "\n".join(f'  user_{u}="{p}"' for u, p in kpw.items())
    jaas = ("KafkaServer {\n  org.apache.kafka.common.security.plain.PlainLoginModule required\n"
            f'  username="admin"\n  password="{kpw["admin"]}"\n{users};\n}};\n')
    (d / "kafka_jaas.conf").write_text(jaas, encoding="utf-8", newline="")
    print("derived  secrets/kafka_jaas.conf")


if __name__ == "__main__":
    main()
