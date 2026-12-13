# ADR 0005: Trino as the dbt engine

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
dbt needs a SQL engine that can read and write Iceberg tables, including incremental `merge`.

## Decision
Use **Trino** with the `dbt-trino` adapter.

## Consequences
- Full Iceberg read/write, including MERGE, so incremental models work.
- **Athena is built on Trino**: the Phase 6 cloud run reuses the same SQL.
- It is a JVM (~1.5–2 GB, capped), and runs only in the `query` profile.

## Alternatives considered
- **DuckDB**: very light and in-process, but Iceberg write support is newer and narrower, and it is a single-user engine.
- **Spark SQL for dbt**: possible, but mixes batch modeling into the streaming cluster.
