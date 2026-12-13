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
	$(COMPOSE) --profile lake --profile stream down

clean: ## Stop everything and DELETE the data volumes
	$(COMPOSE) --profile lake --profile stream down -v --remove-orphans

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
