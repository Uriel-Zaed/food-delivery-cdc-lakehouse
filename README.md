# food-delivery-cdc-lakehouse

[![CI](https://github.com/Uriel-Zaed/food-delivery-cdc-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Uriel-Zaed/food-delivery-cdc-lakehouse/actions/workflows/ci.yml)

A **live data platform for a food delivery app**, running end to end on a laptop.
A simulated production app writes real **inserts, updates and deletes** to Postgres. The platform
behind it captures every change (CDC), streams it into **Apache Iceberg**, models it with **dbt**,
and orchestrates, tests and monitors the whole thing.

> **Status: Phase 1 of 6 complete.** The app and its database run, and the simulator produces a
> realistic change stream. See the [roadmap](#roadmap). Every phase ends with a working demo.

## Why this project
Most portfolio pipelines read append-only events. Real source systems **update and delete** rows.
An order changes status five times, a dish changes price, a customer deletes their account. This
project is built around that reality:

| Skill | Where |
|---|---|
| Change data capture: updates and deletes, not only appends | Postgres WAL → Debezium (Phase 2) |
| Streaming: watermarks, windows, late data, exactly-once | Spark Structured Streaming (Phase 3) |
| Open table format: MERGE, compaction, time travel | Apache Iceberg on MinIO / S3 (Phase 3) |
| Data contracts and schema evolution | Avro + Schema Registry, contract YAML, DLQ (Phase 2–3) |
| Modeling: star schema, SCD2 built from CDC history | dbt on Trino (Phase 4) |
| Orchestration with data-quality checks and freshness SLAs | Dagster (Phase 4) |
| Observability | Prometheus + Grafana: CDC lag, consumer lag, freshness (Phase 5) |
| Infrastructure as code and cost control | Terraform → S3 + Glue + Athena (Phase 6) |

## Architecture

```mermaid
flowchart LR
    SIM[Python simulator<br/>the 'app'] -->|INSERT / UPDATE / DELETE| PG[(Postgres<br/>wal_level=logical)]
    PG -.->|WAL, logical slot| DBZ[Debezium<br/>Kafka Connect]
    DBZ -.->|Avro| RP[[Redpanda<br/>+ Schema Registry]]
    RP -.-> SPARK[Spark Structured<br/>Streaming]
    RP -.-> DLQ[[dlq.* topics]]
    SPARK -.->|bronze · silver · rt metrics| ICE[(Iceberg on MinIO)]
    ICE -.-> TRINO[Trino]
    TRINO -.-> DBT[dbt: gold star schema, SCD2]
    DAG[Dagster] -.-> DBT
    TRINO -.-> ST[Streamlit]
    PROM[Prometheus + Grafana] -.-> RP

    classDef done fill:#d4f4dd,stroke:#2d7a3e,color:#000
    classDef planned fill:#f4f4f4,stroke:#999,stroke-dasharray: 4 4,color:#555
    class SIM,PG done
    class DBZ,RP,SPARK,DLQ,ICE,TRINO,DBT,DAG,ST,PROM planned
```
Solid green: built. Dashed grey: planned. Details: [docs/architecture.md](docs/architecture.md).

## Roadmap
| Phase | Scope | Status |
|---|---|---|
| 1 | Repo, Docker Compose, Postgres schema, order simulator, tests, CI | ✅ Done |
| 2 | Debezium + Redpanda + Schema Registry, data contracts, schema evolution | ⏳ Next |
| 3 | Spark Structured Streaming → Iceberg bronze/silver, deletes, late data, DLQ | ⏳ |
| 4 | dbt on Trino (star schema, SCD2, tests), Dagster assets and checks | ⏳ |
| 5 | Streamlit dashboard, Prometheus/Grafana monitoring and alerts | ⏳ |
| 6 | Terraform on AWS (S3, Glue, Athena), scaling design doc, cost write-up | ⏳ |

## Quickstart
You need **Docker** (Docker Desktop with about 4 GB of memory is plenty for Phase 1) and `make`.
No local Python is needed to run the demo.

```bash
make up          # start Postgres (logical WAL on)
make seed        # migrate + load 8 zones, 40 restaurants, ~480 dishes, 150 couriers, 2,000 customers
make simulate    # start the app simulator in the background, in real time
make stats       # run it again every few seconds: watch orders move and changes add up
make stop-sim    # stop the simulator (data is kept)
```

Want a lot of data quickly? `make simulate-fast` runs 5 simulated hours in 5 real minutes.
Fast runs write event times in the future, so run `make clean seed` before a live demo.

What `make stats` shows after `make simulate-fast` (a real run: 36,668 events, 0 errors):
```
    table_name     | live_rows | inserts | updates | deletes
-------------------+-----------+---------+---------+---------
 courier_locations |       150 |     150 |   31942 |       0
 orders            |       829 |     827 |    3009 |       0
 couriers          |       150 |     150 |    2393 |       0
 customers         |      2081 |    2103 |      47 |      22
 order_items       |      1625 |    1673 |      22 |      50
 menu_items        |       480 |     491 |     164 |      11
```
Updates outnumber inserts, and deletes are real. Some updates come from no app code at all:
deleting a customer or a dish runs `ON DELETE SET NULL` on their orders and order lines. That is exactly the change stream that a
nightly `SELECT ... WHERE updated_at > ...` extract would get wrong, and CDC gets right.

Useful targets: `make help`, `make psql`, `make logs`, `make down`, `make clean` (deletes data).

### Simulator knobs
Set them in `.env` (copy `.env.example`) or pass them as flags:

| Variable | Default | Effect |
|---|---|---|
| `SIM_SPEED` | `1` | 1 = real time, 60 = one simulated minute per second, 0 = as fast as possible |
| `SIM_ORDERS_PER_MINUTE_PEAK` | `4` | demand at the lunch/dinner peak (follows a daily curve) |
| `SIM_BURST_MULTIPLIER` | `1` | chaos: traffic spike (couriers run out, orders get cancelled) |
| `SIM_LATE_SYNC_PCT` | `0` | chaos: deliveries written 2–20 min late with the true `delivered_at` |
| `SIM_POISON_PCT` | `0` | chaos: tips that pass DB constraints but break a business rule |
| `SIM_SEED` | `42` | same seed → same history |

## What the app does
Orders move `placed → accepted → picked_up → delivered`, or get `cancelled` at any stage
(customer, restaurant, no courier, failed delivery). Couriers go on and off shift and stream
their location. Menus change prices and add or remove dishes. Customers sign up, move, and delete
their accounts. The full event catalog and ERD are in [docs/data-model.md](docs/data-model.md).

## Development
```bash
make venv              # Python 3.12 venv with dev tools
make lint              # ruff
make test-unit         # 40 fast tests, no database
make test-integration  # runs the simulator against real Postgres and checks business invariants
```
Integration tests use their own `delivery_test` database and never touch your demo data.

## Running on a laptop
Each layer is a Compose **profile**, so you only run what the current phase needs. Phase 1 uses
under 1 GB of RAM. The heavy JVM services (Kafka Connect, Spark, Trino) arrive in later phases,
with memory caps. See [ADR 0007](docs/adr/0007-compose-profiles-for-laptop-limits.md).

## Repository layout
```
app_db/migrations/    numbered SQL migrations (forward-only, checksummed)
app_db/stats.sql      the `make stats` report
simulator/src/        the app simulator: engine, actors, state machine, Postgres repository
simulator/tests/      unit tests (in-memory) and integration tests (Postgres)
docs/                 architecture, data model, ADRs, runbook, learning notes per phase
```

## Docs
- [Architecture](docs/architecture.md) · [Data model and event catalog](docs/data-model.md) · [Runbook](docs/runbook.md)
- [Architecture Decision Records](docs/adr/)
- Learning notes: [Phase 1: OLTP modeling and the simulator](docs/learning/phase-1.md)

## License
MIT
