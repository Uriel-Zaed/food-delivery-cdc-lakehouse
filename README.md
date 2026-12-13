# food-delivery-cdc-lakehouse

[![CI](https://github.com/Uriel-Zaed/food-delivery-cdc-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/Uriel-Zaed/food-delivery-cdc-lakehouse/actions/workflows/ci.yml)

A **live data platform for a food delivery app**, running end to end on a laptop.
A simulated production app writes real **inserts, updates and deletes** to Postgres. The platform
behind it captures every change (CDC), streams it into **Apache Iceberg**, models it with **dbt**,
and orchestrates, tests and monitors the whole thing.

> **Status: Phase 2 of 6 complete, Phase 5 partly done.** Every row change in the app database
> is captured by Debezium, published to Redpanda as Avro, and governed by data contracts and Schema
> Registry compatibility rules. The CDC path is monitored by Prometheus and Grafana, with alerts
> proven by failure drills. See the [roadmap](#roadmap). Every phase ends with a working demo.

## Why this project
Most portfolio pipelines read append-only events. Real source systems **update and delete** rows.
An order changes status five times, a dish changes price, a customer deletes their account. This
project is built around that reality:

| Skill | Where |
|---|---|
| Change data capture: updates and deletes, not only appends | Postgres WAL → Debezium (Phase 2) ✅ |
| Data contracts and schema evolution | contract YAML + Avro + Schema Registry `FULL_TRANSITIVE` (Phase 2) ✅ |
| Streaming: watermarks, windows, late data, exactly-once | Spark Structured Streaming (Phase 3) |
| Open table format: MERGE, compaction, time travel | Apache Iceberg on MinIO / S3 (Phase 3) |
| Modeling: star schema, SCD2 built from CDC history | dbt on Trino (Phase 4) |
| Orchestration with data-quality checks and freshness SLAs | Dagster (Phase 4) |
| Observability: metrics, dashboards and alerts as code | Prometheus + Grafana: retained WAL, CDC lag, consumer lag (Phase 5a) ✅, freshness (Phase 5b) |
| Infrastructure as code and cost control | Terraform → S3 + Glue + Athena (Phase 6) 🟡 written, not applied |

## Architecture

```mermaid
flowchart LR
    SIM[Python simulator<br/>the 'app'] -->|INSERT / UPDATE / DELETE| PG[(Postgres<br/>wal_level=logical)]
    PG -->|WAL, logical slot| DBZ[Debezium<br/>Kafka Connect]
    DBZ -->|Avro, keyed by PK| RP[[Redpanda<br/>+ Schema Registry]]
    CON[/data contracts/] -.->|compatibility rules| RP
    RP -.-> SPARK[Spark Structured<br/>Streaming]
    RP -.-> DLQ[[dlq.* topics]]
    SPARK -.->|bronze · silver · rt metrics| ICE[(Iceberg on MinIO)]
    ICE -.-> TRINO[Trino]
    TRINO -.-> DBT[dbt: gold star schema, SCD2]
    DAG[Dagster] -.-> DBT
    TRINO -.-> ST[Streamlit]
    PROM[Prometheus + Grafana<br/>alerts] -->|scrape| PG & DBZ & RP

    classDef done fill:#d4f4dd,stroke:#2d7a3e,color:#000
    classDef planned fill:#f4f4f4,stroke:#999,stroke-dasharray: 4 4,color:#555
    class SIM,PG,DBZ,RP,CON,PROM done
    class SPARK,DLQ,ICE,TRINO,DBT,DAG,ST planned
```
Solid green: built. Dashed grey: planned. Details: [docs/architecture.md](docs/architecture.md).

## Roadmap
| Phase | Scope | Status |
|---|---|---|
| 1 | Repo, Docker Compose, Postgres schema, order simulator, tests, CI | ✅ Done |
| 2 | Debezium + Redpanda + Schema Registry, data contracts, schema evolution, failure drills | ✅ Done |
| 3 | Spark Structured Streaming → Iceberg bronze/silver, deletes, late data, DLQ | ⏳ Next |
| 4 | dbt on Trino (star schema, SCD2, tests), Dagster assets and checks | ⏳ |
| 5 | Streamlit dashboard, Prometheus/Grafana monitoring and alerts | 🟡 5a done: CDC monitoring and alerts. 5b (Spark and freshness metrics, Streamlit) after Phase 3 |
| 6 | Terraform on AWS (S3, Glue, Athena), scaling design doc, cost write-up | 🟡 Partly done: Terraform written and checked in CI ([6a](#aws-phase-6a-terraform)), not yet applied |

## Quickstart
You need **Docker** (Docker Desktop with 4 GB of memory is enough through Phase 2) and `make`.
No local Python is needed to run the demo.

### 1. The app
```bash
make up          # start Postgres (logical WAL on)
make seed        # migrate + load 8 zones, 40 restaurants, ~480 dishes, 150 couriers, 2,000 customers
make simulate    # start the app simulator in the background, in real time
make stats       # orders by status, and insert/update/delete counters per table
```

### 2. Change data capture
```bash
make cdc-up      # Redpanda + Schema Registry, Kafka Connect/Debezium, Console; registers the connector
make cdc-tail    # watch every change live (TABLES="orders customers" to filter)
```
Open **http://localhost:8080** (Redpanda Console) for topics, Avro-decoded messages, schemas and
the connector. A slice of `make cdc-tail`:
```
customers   DELETE    customer_id=841     p0@671  was customer_id=841, full_name=Anna Guit, ...   [lsn=42834392 tx=35820 capture_lag=349ms]
customers   TOMBSTONE customer_id=841     p0@672  (value=null: lets a compacted topic forget this key)
menu_items  UPDATE    menu_item_id=471    p2@167  price_cents: 1400 -> 1500                         [lsn=42948624 tx=35949 capture_lag=460ms]
orders      UPDATE    order_id=826        p2@265  status: placed -> accepted; accepted_at: None -> 2026-12-13T20:15:16Z
orders      UPDATE    order_id=826        p2@266  courier_id: None -> 126                           [same tx=36067]
```

### 3. Prove nothing was lost
```bash
make stop-sim
make cdc-verify  # replays every topic from offset 0 and compares it with Postgres, field by field
```
```
table                   events (c/u/d/r)   db rows  replayed  result
app.customers           0/0/1/2081            2080      2080  OK
app.order_items         14/0/0/1623           1637      1637  OK
app.orders              5/4/0/827              832       832  OK
...
```

### 4. Data contracts
```bash
make contracts-check   # does Postgres, and the live Schema Registry, still honour every contract?
make contracts-whatif  # ask the registry which schema changes it would accept
```
```
cdc.app.orders-value (version 1, compatibility FULL_TRANSITIVE):
  ACCEPTED  add an optional column (nullable, default null)
  REJECTED  add a required column (NOT NULL, no default)
  REJECTED  drop a required column (restaurant_id)
  REJECTED  change a column's type (subtotal_cents: int -> string)
```

### 5. Monitoring and alerts
```bash
make observe-up  # Prometheus + Grafana + postgres_exporter; creates the read-only `monitor` role
```
Open **http://localhost:3000** (Grafana: anyone can view read-only; admin login `admin`/`admin`
from `.env.example`). The **CDC pipeline** dashboard opens by default: replication slot and
retained WAL, Debezium state and capture lag, throughput per topic, consumer lag, and the six CDC
alerts with links to the [runbook](docs/runbook.md#phase-5a-observability). Prometheus is at
http://localhost:9090. `make observe-down` stops them.

Drill it: with the simulator running, `make cdc-pause`. The connector alert fires after about
1m15s, the heartbeat and retained-WAL pages after about 3–3.5 minutes. `make cdc-resume` clears
them within a minute. Below: the second pause drill, with the retained-WAL, heartbeat and
connector alerts firing.

![CDC pipeline dashboard during the pause drill](docs/img/drill-pause-wal-firing.png)

Useful targets: `make help`, `make cdc-status`, `make cdc-slot` (WAL held by the replication
slot), `make cdc-pause` / `make cdc-resume`, `make psql`, `make down`, `make clean` (deletes data).

### Schema evolution demo
```bash
make clean
MIGRATE_TARGET=001 make cdc-up                                # the app on its original schema
docker compose --profile core --profile sim up -d simulator   # orders flow: Avro schema version 1
make migrate                       # 002 adds orders.promo_code (nullable) while the app runs
docker compose --profile core --profile sim restart simulator # the app starts writing promo codes
curl -s localhost:18081/subjects/cdc.app.orders-value/versions   # [1,2]: accepted, no consumer breaks
```

### Simulator knobs
Set them in `.env` (copy `.env.example`) or pass them as flags:

| Variable | Default | Effect |
|---|---|---|
| `SIM_SPEED` | `1` | 1 = real time, 60 = one simulated minute per second, 0 = as fast as possible |
| `SIM_ORDERS_PER_MINUTE_PEAK` | `4` | demand at the lunch/dinner peak (follows a daily curve) |
| `SIM_BURST_MULTIPLIER` | `1` | chaos: traffic spike (couriers run out, orders get cancelled) |
| `SIM_LATE_SYNC_PCT` | `0` | chaos: deliveries written 2–20 min late with the true `delivered_at` |
| `SIM_POISON_PCT` | `0` | chaos: tips that pass DB constraints but break a business rule |
| `SIM_PROMO_CODE_PCT` | `0.15` | share of orders with a promo code (after migration 002) |
| `SIM_SEED` | `42` | same seed → same history |

`make simulate-fast` runs 5 simulated hours in 5 real minutes. Fast runs write event times in
the future, so run `make clean seed` before a live demo.

## What the app does
Orders move `placed → accepted → picked_up → delivered`, or get `cancelled` at any stage
(customer, restaurant, no courier, failed delivery). Couriers go on and off shift and stream
their location. Menus change prices and add or remove dishes. Customers sign up, move, and delete
their accounts. The full event catalog and ERD are in [docs/data-model.md](docs/data-model.md).

## Tested failure modes
Each one was run on purpose; results and fixes are in the [runbook](docs/runbook.md).

| Drill | What happened | Data loss |
|---|---|---|
| `kill -9` Kafka Connect mid-traffic | slot went inactive and held WAL; on restart Debezium resumed from its last committed LSN | none (`cdc-verify` OK) |
| Pause the connector 2 minutes | retained WAL grew 29 kB → 252 kB; drained within 15 s of resume | none |
| Pause, with monitoring on (Phase 5a) | "connector not RUNNING" fired after 1m13s, the retained-WAL page after 3m33s (338 KiB), the end-to-end heartbeat page after about 3 min; all cleared within 42 s of resume | none (`cdc-verify` OK) |
| `kill -9` Kafka Connect, with monitoring on | "connector not RUNNING" fired after 1m11s, slot inactive after 2m11s, heartbeat page after 2m51s; cleared 26 s after restart | none |
| Stop Postgres under the connector | retriable error, backoff, automatic reconnect, task stayed RUNNING | none |
| Ship `tip_cents int → bigint` | contract check flags it; at runtime the registry returns 409 and the task FAILS instead of publishing an incompatible schema | none, but the slot holds WAL until someone acts |

## Development
```bash
make venv              # local venv with dev tools (Python 3.11+, picked by .python-version)
make lint              # ruff
make test-unit         # 54 fast tests, no database (includes observability file checks)
make test-integration  # 11 tests: simulator invariants + contract checks against real Postgres
make test-e2e          # CDC end-to-end tests + observability checks (needs `make cdc-up observe-up`)
```
Integration tests use their own `delivery_test` database and never touch your demo data. CI runs
lint, unit, integration, the full CDC end-to-end suite, and a Docker smoke test.

## AWS (Phase 6a): Terraform
[`infra/terraform/`](infra/terraform/) describes the smallest AWS footprint for this lakehouse:
an S3 lake bucket and an Athena results bucket (private, SSE-S3, TLS-only, lifecycle rules), Glue
databases `bronze` / `silver` / `gold`, an Athena engine v3 workgroup with a **1 GiB scan cap per
query**, one least-privilege IAM role for Spark and dbt, and a **$5/month budget alarm**. About
$1/month in light use; `make tf-destroy` takes it to $0. Terraform, tflint and checkov run from
pinned Docker images, so there is nothing to install.
```bash
make tf-validate tf-lint   # offline: what CI runs
make tf-plan               # with YOUR AWS credentials; then tf-apply, tf-output, tf-destroy
```
Not applied yet: the [Terraform README](infra/terraform/README.md) has the apply → verify →
destroy walkthrough, the switch from MinIO + REST catalog to S3 + Glue, and a cost table.

## Running on a laptop
Each layer is a Compose **profile**, so you only run what the current phase needs. Through Phase 2
the whole stack uses about 1 GB of RAM (Kafka Connect ~550 MB, Redpanda ~230 MB, Postgres ~60 MB,
Console ~50 MB). The `observe` profile adds about 0.45 GB (Grafana ~330 MB,
Prometheus ~85 MB, postgres_exporter ~30 MB; limits 512/192/64 MB). Spark and Trino arrive later, with memory caps.
See [ADR 0007](docs/adr/0007-compose-profiles-for-laptop-limits.md).

| Port | Service |
|---|---|
| 5432 | Postgres |
| 8080 | Redpanda Console |
| 8083 | Kafka Connect REST API |
| 18081 | Schema Registry |
| 19092 | Kafka API (from the host) |
| 19644 | Redpanda Admin API and metrics |
| 3000 | Grafana (Phase 5a) |
| 9090 | Prometheus (Phase 5a) |

Every host port can be moved with a variable in `.env` (`POSTGRES_PORT`, `CONSOLE_PORT`,
`CONNECT_PORT`, `KAFKA_PORT`, `SCHEMA_REGISTRY_PORT`, `REDPANDA_ADMIN_PORT`, `GRAFANA_PORT`,
`PROMETHEUS_PORT`); see `.env.example`. Host-side tools then need `CDC_CONNECT_URL`,
`CDC_BOOTSTRAP_SERVERS`, `CDC_SCHEMA_REGISTRY_URL`, `DATABASE_URL`, `PROMETHEUS_PORT` and
`GRAFANA_PORT` pointed at the new ports.

## Repository layout
```
app_db/migrations/    numbered SQL migrations (forward-only, checksummed)
simulator/            the app simulator: engine, actors, state machine, Postgres repository
cdc/connect/          Kafka Connect image: Debezium + Avro converter + JMX exporter (pinned, checksummed)
cdc/connectors/       the Debezium connector config (config as code)
cdc/postgres/         CDC role, publication and heartbeat setup; slot report
cdc/src/cdc_tools/    `cdc` CLI: register, tail, verify, contracts
observe/              Prometheus config, postgres_exporter queries, monitoring role, Grafana dashboard and alerts (as code)
contracts/            data contracts, one YAML per dataset
docs/                 architecture, data model, ADRs, runbook, learning notes per phase
infra/terraform/      AWS footprint as code: S3, Glue, Athena, IAM, Budgets (Phase 6a)
```

## Docs
- [Architecture](docs/architecture.md) · [Data model and event catalog](docs/data-model.md) · [Data contracts](contracts/README.md) · [Runbook](docs/runbook.md)
- [Architecture Decision Records](docs/adr/)
- Learning notes: [Phase 1: OLTP modeling and the simulator](docs/learning/phase-1.md) · [Phase 2: CDC, Kafka and data contracts](docs/learning/phase-2.md) · [Phase 5a: observing a CDC pipeline](docs/learning/phase-5a-observability.md) · [Phase 6a: Terraform, least privilege and cost guardrails](docs/learning/phase-6a-terraform.md)

## License
MIT
