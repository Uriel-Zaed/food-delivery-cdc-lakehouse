# Everything you need to run the project. `make help` lists the targets.
SHELL := /bin/bash
# Optional local overrides (.env), also visible to the commands below.
-include .env
export
COMPOSE := docker compose --profile core --profile sim --profile cdc --profile tools
PY := .venv/bin/python
PSQL := docker compose --profile core exec -T postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v ON_ERROR_STOP=1'
SIM := $(COMPOSE) run --rm --build simulator
TOOLS := $(COMPOSE) run --rm cdc-tools

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# ---------- stack ----------
.PHONY: up down clean ps logs psql
up: ## Start Postgres and wait until it is healthy
	docker compose --profile core up -d --wait postgres

down: ## Stop every container (data is kept)
	$(COMPOSE) --profile lake --profile stream --profile observe down

clean: ## Stop everything and DELETE the data volumes
	$(COMPOSE) --profile lake --profile stream --profile observe down -v --remove-orphans

ps: ## Show running services
	$(COMPOSE) ps

logs: ## Follow simulator logs
	$(COMPOSE) logs -f simulator

psql: ## Open a psql shell on the app database
	docker compose --profile core exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

# ---------- app database ----------
.PHONY: migrate seed stats
migrate: up ## Apply database migrations (safe to run again; MIGRATE_TARGET=001 stops early)
	$(SIM) migrate $(if $(MIGRATE_TARGET),--target $(MIGRATE_TARGET))

seed: migrate ## Load reference data: zones, restaurants, menus, couriers, customers
	$(SIM) seed

stats: ## Show orders by status and insert/update/delete counters
	@$(PSQL) < app_db/stats.sql

# ---------- simulator ----------
.PHONY: simulate simulate-fast stop-sim
simulate: seed ## Run the simulator live (1x speed) in the background until stopped
	$(COMPOSE) up -d --build simulator
	@echo "Simulator running. 'make stats' to watch, 'make logs' to follow, 'make stop-sim' to stop."

simulate-fast: seed ## Run 5 real minutes at 60x speed (5 simulated hours) in the foreground
	$(SIM) run --speed 60 --duration-minutes 300

stop-sim: ## Stop the background simulator
	$(COMPOSE) stop simulator

# ---------- change data capture (Phase 2) ----------
.PHONY: cdc-up cdc-setup cdc-register cdc-status cdc-tail cdc-verify cdc-slot cdc-pause cdc-resume cdc-down
cdc-up: seed ## Start Redpanda, Debezium and Console, set up Postgres, apply contracts, register the connector
	docker compose --profile core --profile cdc up -d --build --wait postgres redpanda connect console
	$(MAKE) --no-print-directory cdc-setup contracts-apply cdc-register
	@echo "CDC running. Console: http://localhost:8080  |  'make cdc-tail' to watch changes"

cdc-setup: ## Create the debezium role, publication and heartbeat table (idempotent)
	@docker compose --profile core exec -T -e DBZ_PASSWORD="$${DEBEZIUM_DB_PASSWORD:-debezium}" postgres \
		sh -c 'psql -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v ON_ERROR_STOP=1 -v dbz_password="$$DBZ_PASSWORD"' < cdc/postgres/setup.sql

cdc-register: ## Create or update the Debezium connector from cdc/connectors/postgres-app.json
	$(TOOLS) register

cdc-status: ## Connector and task state
	$(TOOLS) status

cdc-tail: ## Watch change events live (TABLES="orders customers" to filter)
	$(TOOLS) tail $(TABLES)

cdc-verify: ## Replay every topic and compare with Postgres (stop the simulator first)
	$(TOOLS) verify

cdc-slot: ## How much WAL the replication slot is holding back
	@$(PSQL) < cdc/postgres/slot.sql

cdc-pause: ## Pause the connector (failure drill: watch `make cdc-slot` grow)
	$(TOOLS) pause

cdc-resume: ## Resume the connector from its last committed position
	$(TOOLS) resume

cdc-down: ## Stop the CDC services (Postgres keeps running)
	docker compose --profile cdc stop redpanda connect console

# ---------- observability (Phase 5a) ----------
OBSERVE := docker compose --profile core --profile cdc --profile observe
.PHONY: observe-up observe-setup observe-down observe-reload
observe-up: ## Start Prometheus, Grafana and the Postgres exporter (run after `make cdc-up`)
	$(OBSERVE) up -d --build --wait postgres redpanda connect prometheus grafana postgres-exporter
	$(MAKE) --no-print-directory observe-setup
	@echo "Grafana: http://localhost:$${GRAFANA_PORT:-3000} (anonymous read-only; admin login in .env)  |  Prometheus: http://localhost:$${PROMETHEUS_PORT:-9090}"

observe-setup: ## Create the read-only `monitor` role and turn on Redpanda consumer-lag metrics (idempotent)
	@docker compose --profile core exec -T -e MON_PASSWORD="$${MONITOR_DB_PASSWORD:-monitor}" postgres \
		sh -c 'psql -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v ON_ERROR_STOP=1 -v monitor_password="$$MON_PASSWORD"' < observe/postgres/monitoring.sql
	@docker compose --profile cdc exec -T redpanda rpk cluster config set enable_consumer_group_metrics '["group","partition","consumer_lag"]' >/dev/null
	@docker compose --profile cdc exec -T redpanda rpk cluster config set consumer_group_lag_collection_interval_sec 15 >/dev/null
	@echo "Redpanda consumer-group lag metrics on (refreshed every 15 s)"

observe-reload: ## Re-read prometheus.yml after editing it (Grafana re-reads dashboards by itself)
	curl -fsS -X POST http://localhost:$${PROMETHEUS_PORT:-9090}/-/reload && echo "Prometheus config reloaded"

observe-down: ## Stop Prometheus, Grafana and the exporter (metrics history is kept)
	docker compose --profile observe stop prometheus grafana postgres-exporter

# ---------- data contracts ----------
.PHONY: contracts-check contracts-apply contracts-whatif
contracts-check: ## Check Postgres and the Schema Registry against every contract
	$(TOOLS) contracts check-source
	$(TOOLS) contracts check-registry

contracts-apply: ## Set Schema Registry compatibility modes from the contracts
	$(TOOLS) contracts apply

contracts-whatif: ## Ask the registry which schema changes it would accept (DATASET=orders)
	$(TOOLS) contracts whatif --dataset $(or $(DATASET),orders)

# ---------- streaming lakehouse (Phase 3) ----------
LAKE_COMPOSE := docker compose --profile core --profile cdc --profile lake --profile stream --profile tools
SPARK_TOOLS := $(LAKE_COMPOSE) run --rm --no-deps spark-tools

.PHONY: lake-up lake-setup lake-down stream-up stream-logs stream-stop stream-verify lake-maintain lake-time-travel lake-sql
lake-up: up ## Start MinIO and the Iceberg REST catalog (its state lives in Postgres)
	$(MAKE) --no-print-directory lake-setup
	docker compose --profile core --profile lake up -d --build --wait minio iceberg-rest
	@echo "Lake running. MinIO console: http://localhost:$${MINIO_CONSOLE_PORT:-9001}  |  REST catalog: http://localhost:$${ICEBERG_REST_PORT:-8181}/v1/config"

lake-setup: ## Create the iceberg role and the iceberg_catalog database (idempotent)
	@docker compose --profile core exec -T -e ICEBERG_PASSWORD="$${ICEBERG_DB_PASSWORD:-iceberg}" postgres \
		sh -c 'psql -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v ON_ERROR_STOP=1 -v iceberg_password="$$ICEBERG_PASSWORD"' < lake/postgres/setup.sql

stream-up: cdc-up lake-up ## CDC + lake + the Spark streaming app (bronze, silver, DLQ, real-time metrics)
	docker compose --profile core --profile cdc --profile lake --profile stream up -d --build --wait spark
	@echo "Spark running. UI: http://localhost:$${SPARK_UI_PORT:-4040}  |  'make stream-logs' to follow, 'make stream-verify' to check"

stream-logs: ## Follow the Spark app's batch and progress logs
	$(LAKE_COMPOSE) logs -f spark

stream-stop: ## Stop the Spark app (its checkpoints keep its position)
	$(LAKE_COMPOSE) stop spark

stream-verify: ## Kafka offsets vs bronze, silver vs Postgres (stop the simulator first)
	$(LAKE_COMPOSE) run --rm --build lake-tools verify

lake-maintain: ## Compact, rewrite delete files, expire snapshots (ONLY=orders EXPIRE_MINUTES=60)
	$(SPARK_TOOLS) maintain $(if $(ONLY),--only $(ONLY)) $(if $(EXPIRE_MINUTES),--expire-minutes $(EXPIRE_MINUTES))

lake-time-travel: ## A deleted row as it was before its delete (TABLE=orders KEY=123)
	$(SPARK_TOOLS) time-travel --table $(or $(TABLE),orders) $(if $(KEY),--key $(KEY))

lake-sql: ## Run Spark SQL on the lake: make lake-sql Q="SELECT count(*) FROM silver.orders"
	$(SPARK_TOOLS) sql "$(Q)"

lake-down: ## Stop Spark, the catalog and MinIO (data is kept)
	$(LAKE_COMPOSE) stop spark iceberg-rest minio

# ---------- development ----------
.PHONY: venv lint format test test-unit test-integration test-e2e test-lake
venv: ## Create the local Python venv (Python 3.11+, picked by .python-version)
	python3 -m venv .venv && $(PY) -m pip install -q --upgrade pip && $(PY) -m pip install -q -e ".[dev]"

lint: ## Lint and format-check Python code
	$(PY) -m ruff check .
	$(PY) -m ruff format --check .

format: ## Auto-fix lint issues and format code
	$(PY) -m ruff check --fix .
	$(PY) -m ruff format .

test-unit: ## Unit tests (no database needed)
	$(PY) -m pytest -m "not integration and not e2e"

test-integration: up ## Integration tests against the Compose Postgres (in a separate test database)
	$(PY) -m pytest -m integration

test-e2e: ## End-to-end CDC tests (needs `make cdc-up`)
	$(PY) -m pytest -m "e2e and not lake"

test-lake: ## End-to-end lake tests: app -> CDC -> Spark -> Iceberg (needs `make stream-up`)
	$(PY) -m pytest -m lake

test: test-unit test-integration ## All tests

# ---------- AWS infrastructure (Phase 6, Terraform) ----------
# Terraform, tflint and checkov run from pinned Docker images: nothing to install on the host.
# fmt / validate / lint never talk to AWS. plan / apply / destroy use YOUR credentials
# (~/.aws profile or AWS_* environment variables) and never run in CI. See infra/terraform/README.md.
TF_VERSION := 1.17.3
TFLINT_VERSION := v0.66.0
CHECKOV_VERSION := 3.4.15
TF_DIR := $(CURDIR)/infra/terraform
TF_RUN := docker run --rm -u $$(id -u):$$(id -g) -e HOME=/tmp -v $(TF_DIR):/workspace -w /workspace
TF := $(TF_RUN) hashicorp/terraform:$(TF_VERSION)
TF_AWS := $(TF_RUN) -it -v $(HOME)/.aws:/tmp/.aws:ro -e AWS_PROFILE -e AWS_REGION -e AWS_ACCESS_KEY_ID \
	-e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN -e TF_VAR_budget_alert_email hashicorp/terraform:$(TF_VERSION)

.PHONY: tf-fmt tf-fmt-check tf-validate tf-lint tf-plan tf-apply tf-output tf-destroy tf-upgrade
tf-fmt: ## Format the Terraform files in place
	$(TF) fmt -recursive

tf-fmt-check: ## Fail if any Terraform file is not formatted (what CI runs)
	$(TF) fmt -check -recursive -diff

tf-validate: ## Validate the Terraform config offline (no AWS credentials, no backend)
	$(TF) init -backend=false -input=false
	$(TF) validate

tf-lint: ## tflint (AWS ruleset) and checkov security scan, offline
	$(TF_RUN) --entrypoint sh ghcr.io/terraform-linters/tflint:$(TFLINT_VERSION) -c 'tflint --init && tflint --recursive'
	docker run --rm -v $(TF_DIR):/tf bridgecrew/checkov:$(CHECKOV_VERSION) -d /tf --framework terraform --compact --quiet

tf-plan: ## Plan against YOUR AWS account (needs credentials and terraform.tfvars; never run in CI)
	$(TF_AWS) init -input=false
	$(TF_AWS) plan -input=false -out=tfplan

tf-apply: ## Apply the plan saved by `make tf-plan` (creates billable resources)
	$(TF_AWS) apply -input=false tfplan

tf-output: ## Print bucket, Glue databases, workgroup and role ARN for Spark/dbt config
	$(TF_AWS) output

tf-destroy: ## Delete everything Terraform created (back to zero cost)
	$(TF_AWS) destroy

tf-upgrade: ## Upgrade providers within the pinned range and re-lock for Linux and macOS
	$(TF) init -backend=false -upgrade -input=false
	$(TF) providers lock -platform=linux_amd64 -platform=linux_arm64 -platform=darwin_amd64 -platform=darwin_arm64
