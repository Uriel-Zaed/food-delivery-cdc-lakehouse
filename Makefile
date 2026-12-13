# Everything you need to run the project. `make help` lists the targets.
SHELL := /bin/bash
COMPOSE := docker compose --profile core --profile sim
PY := .venv/bin/python
PSQL := docker compose --profile core exec -T postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -v ON_ERROR_STOP=1'
SIM := $(COMPOSE) run --rm --build simulator

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# ---------- stack ----------
.PHONY: up down clean ps logs psql
up: ## Start Postgres and wait until it is healthy
	docker compose --profile core up -d --wait postgres

down: ## Stop every container (data is kept)
	$(COMPOSE) down

clean: ## Stop everything and DELETE the data volumes
	$(COMPOSE) down -v --remove-orphans

ps: ## Show running services
	$(COMPOSE) ps

logs: ## Follow simulator logs
	$(COMPOSE) logs -f simulator

psql: ## Open a psql shell on the app database
	docker compose --profile core exec postgres sh -c 'psql -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"'

# ---------- app database ----------
.PHONY: migrate seed stats
migrate: up ## Apply database migrations (safe to run again)
	$(SIM) migrate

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

# ---------- development ----------
.PHONY: venv lint format test test-unit test-integration
venv: ## Create the local Python venv (Python 3.12, picked by .python-version)
	python3 -m venv .venv && $(PY) -m pip install -q --upgrade pip && $(PY) -m pip install -q -e ".[dev]"

lint: ## Lint and format-check Python code
	$(PY) -m ruff check .
	$(PY) -m ruff format --check .

format: ## Auto-fix lint issues and format code
	$(PY) -m ruff check --fix .
	$(PY) -m ruff format .

test-unit: ## Unit tests (no database needed)
	$(PY) -m pytest -m "not integration"

test-integration: up ## Integration tests against the Compose Postgres (in a separate test database)
	$(PY) -m pytest -m integration

test: test-unit test-integration ## All tests
