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
	$(COMPOSE) --profile observe down

clean: ## Stop everything and DELETE the data volumes
	$(COMPOSE) --profile observe down -v --remove-orphans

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

# ---------- development ----------
.PHONY: venv lint format test test-unit test-integration test-e2e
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
	$(PY) -m pytest -m e2e

test: test-unit test-integration ## All tests
