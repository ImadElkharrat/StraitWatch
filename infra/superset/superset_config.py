"""Superset configuration (T8.2). Every secret is read from a Docker secret file, never from the image or the repo."""
from pathlib import Path


def _secret(name: str) -> str:
    return Path(f"/run/secrets/{name}").read_text(encoding="utf-8").strip()


SECRET_KEY = _secret("superset_secret_key")
SQLALCHEMY_DATABASE_URI = f"postgresql+psycopg2://svc_superset:{_secret('superset_db_password')}@pg-meta:5432/superset"

# single-node demo: no Redis → simple in-process cache, no async queries
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
DATA_CACHE_CONFIG = CACHE_CONFIG
# DASHBOARD_RBAC (T9.2): a dashboard with roles is visible only to those roles (access matrix: viewer → executive only)
FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True, "ENABLE_TEMPLATE_PROCESSING": True, "DASHBOARD_RBAC": True}
FAB_ADD_SECURITY_API = True         # roles / users managed as code by tools/rbac_setup.py
WTF_CSRF_ENABLED = True
TALISMAN_ENABLED = False            # served over plain HTTP on localhost in the demo
SQLLAB_TIMEOUT = 300
SUPERSET_WEBSERVER_TIMEOUT = 300
ROW_LIMIT = 50000
BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {"fr": {"flag": "fr", "name": "Français"}, "en": {"flag": "us", "name": "English"}}
