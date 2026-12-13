# ADR 0006: Dagster for orchestration

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
The batch side (dbt models, Iceberg maintenance, quality checks) needs scheduling, lineage,
data-quality checks and freshness SLAs. Airflow is already shown in another portfolio repo.

## Decision
Use **Dagster** with software-defined assets, `dagster-dbt`, asset checks and freshness policies.

## Consequences
- Lineage from source tables to gold marts in one graph, with dbt tests shown as asset checks.
- Freshness SLAs come from the data contracts, so a stopped stream turns a check red.
- It shows a second orchestration paradigm next to Airflow (assets vs tasks), a common interview comparison.

## Alternatives considered
- **Airflow**: already demonstrated; task-centric, with no native asset lineage or checks.
- **Prefect**: lighter, but less asset-focused.
