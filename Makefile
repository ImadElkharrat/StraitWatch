# StraitWatch — common commands. Works with GNU make (Linux/macOS/WSL, or Git Bash + make on Windows).
SHELL := /bin/bash
export MSYS_NO_PATHCONV := 1
include .env
export
DC      := docker compose
SPARK   := straitwatch/spark:$(SPARK_TAG)
OFFLINE := --network none --hostname localhost -e SPARK_LOCAL_IP=127.0.0.1
MOUNTS  := $(foreach dir,src tests tools infra config sql,-v "$(CURDIR)/$(dir):/opt/app/$(dir):ro")

.PHONY: help secrets build-spark build-recorder up-core down ps topics rec-up rec-logs spark-smoke spark-smoke-offline test test-parity test-local lint

help:            ## list targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | sed 's/:.*##/ —/'

secrets:         ## generate ./secrets (pepper, DB passwords) — never overwrites
	python tools/make_secrets.py

build-spark:     ## build the Spark image (jars baked in)
	docker build -f infra/spark/Dockerfile --build-arg SPARK_BASE_TAG=$(SPARK_BASE_TAG) -t $(SPARK) .

build-recorder:
	docker build -f infra/recorder/Dockerfile -t straitwatch/ais-recorder:0.1.0 .

up-core:         ## start profile core (Kafka, Connect, PostgreSQL x2, Spark master/worker, topics)
	$(DC) --profile core up -d

down:            ## stop everything (volumes kept)
	$(DC) --profile '*' down

ps:
	$(DC) --profile '*' ps -a

topics:          ## describe Kafka topics
	docker exec kafka /opt/kafka/bin/kafka-topics.sh --command-config /tmp/hc.properties --bootstrap-server localhost:9092 --describe

rec-up:          ## start the AIS recorder (T0.4)
	$(DC) --profile rec up -d --no-build

rec-logs:
	docker logs --tail 30 ais-recorder; tail -5 data/recordings/coverage.csv 2>/dev/null || true

spark-smoke:     ## T1.3: Delta write/read on the cluster
	docker run --rm --name smoke-driver --hostname smoke-driver --network straitwatch_data \
	  -v straitwatch_lakehouse:/lakehouse $(SPARK) /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
	  --conf spark.driver.host=smoke-driver --conf spark.executor.memory=512m --conf spark.cores.max=2 \
	  /opt/app/src/straitwatch/batch/smoke.py

spark-smoke-offline: ## T1.3: same job with NO network (proves jars are baked)
	docker run --rm $(OFFLINE) -v straitwatch_lakehouse:/lakehouse $(SPARK) \
	  /opt/spark/bin/spark-submit --master 'local[2]' /opt/app/src/straitwatch/batch/smoke.py

test: TEST_PATH := /opt/app/tests
test-parity: TEST_PATH := /opt/app/tests/parity
test test-parity: ## run all tests or only parity tests inside the Spark image, offline
	docker run --rm $(OFFLINE) $(MOUNTS) -e PYTHONDONTWRITEBYTECODE=1 $(SPARK) \
	  python3 -m pytest -q -p no:cacheprovider $(TEST_PATH)

test-local:      ## non-Spark unit tests on the host
	python -m pytest -q -m "not spark"

lint:            ## ruff
	ruff check src tools tests

# ---------------------------------------------------------------- WP8 restitution
.PHONY: build-superset db-roles up-serve catalog superset-assets superset-import superset-verify grafana-dashboards

build-superset:  ## T8.2: Superset image (pyhive/thrift drivers + config)
	docker build -t straitwatch/superset:$(SUPERSET_TAG) infra/superset

db-roles:        ## service accounts svc_grafana_ro / svc_superset (+ superset metadata DB), idempotent
	docker exec -i pg-meta psql -U meta -d postgres -v ON_ERROR_STOP=1 \
	  -v grafana_pw="$$(cat secrets/grafana_db_password)" -v superset_pw="$$(cat secrets/superset_db_password)" \
	  -v analyst_pw="$$(cat secrets/user_analyst_password)" -v data_engineer_pw="$$(cat secrets/user_data_engineer_password)" \
	  -v dpo_auditor_pw="$$(cat secrets/user_dpo_auditor_password)" \
	  < infra/postgres/roles.sql

up-serve:        ## T8.1/T8.2: Spark Thrift Server, catalogue registration, then Superset (imports the 4 dashboards)
	$(DC) --profile core --profile serve up -d --wait spark-thrift
	$(MAKE) catalog
	$(DC) --profile core --profile serve up -d --wait superset

catalog:         ## T8.1: (re)generate sql/ddl and register the Delta tables + v_traffic_unified in the Thrift Server
	python tools/gen_ddl.py
	docker exec -i spark-thrift bash -s < tools/register_catalog.sh

superset-assets: ## T8.2: rebuild the 4 dashboards through the API, verify every chart, export infra/superset/assets
	python tools/superset_assets.py

superset-import: ## T8.2: import the versioned assets into a running Superset
	docker exec superset superset import-dashboards -p /app/straitwatch-assets/straitwatch_dashboards.zip -u admin

superset-verify: ## T8.2: 4 dashboards present and every chart returns rows
	python tools/superset_assets.py --verify-only

grafana-dashboards: ## T8.3: regenerate the Grafana dashboard JSON (provisioned as code)
	python tools/grafana_dashboards.py

# ---------------------------------------------------------------- WP9 governance, security, GDPR
.PHONY: catalog-docs rbac security-tests cdc-sync erasure-dry-run governance-dry-run governance-run

catalog-docs:    ## T9.1: data dictionary, glossary, lineage (Mermaid) + coverage checks (fails if incomplete)
	python tools/gen_catalog.py

rbac:            ## T9.2: access matrix in Superset, Grafana, Airflow (PostgreSQL: make db-roles)
	python tools/rbac_setup.py

security-tests:  ## T9.2: negative/positive access tests → docs/evidence/security_tests.md
	python tools/security_tests.py

cdc-sync:        ## dev: drain the CDC topics into Bronze then Silver (erasure requests, port calls, registry)
	bash tools/oneshot.sh stream "bronze_cdc,silver_cdc"

erasure-dry-run: ## T9.3: what the erasure job WOULD delete for each pending request
	bash tools/oneshot.sh job batch/erasure.py --dry-run

governance-dry-run: ## T7.4/T9.3: governance DAG in dry-run (retention, erasure, verification, catalogue sync)
	bash tools/airflow_run.sh straitwatch_governance_daily '{"dry_run": true}'

governance-run:  ## T9.3: governance DAG for real — DELETES data (retention + erasure requests) — demo: stop streaming first
	bash tools/airflow_run.sh straitwatch_governance_daily '{"dry_run": false}'
