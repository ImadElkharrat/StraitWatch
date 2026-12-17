#!/bin/bash
# pg-meta: serving DB (schemas rt / ops / vault, plan §7.5). Roles and grants come in T9.2.
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE DATABASE serving;
SQL
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname serving <<SQL
CREATE SCHEMA rt;
CREATE SCHEMA ops;
CREATE SCHEMA vault;
REVOKE ALL ON SCHEMA vault FROM PUBLIC;
SQL
# WP7 — metadata databases for Airflow and MLflow
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres <<SQL
CREATE DATABASE airflow;
CREATE DATABASE mlflow;
SQL
