# Architecture

## Target (all phases)

```mermaid
flowchart TB
    subgraph source[Source: the app]
        SIM[Python simulator] -->|INSERT / UPDATE / DELETE| PG[(Postgres 17<br/>wal_level=logical)]
    end
    subgraph cdc[Phase 2: change capture and contracts]
        DBZ[Debezium on Kafka Connect<br/>pgoutput, replication slot]
        RP[[Redpanda: Kafka API<br/>+ Schema Registry]]
        DBZ -->|Avro, one topic per table| RP
    end
    subgraph lake[Phase 3: streaming lakehouse]
        SS[Spark Structured Streaming]
        B[(bronze: raw CDC envelope, append-only)]
        S[(silver: current state via MERGE INTO)]
        RT[(rt_metrics: windowed aggregates)]
        Q[(quarantine + dlq.* topics)]
        SS --> B & S & RT & Q
    end
    subgraph serve[Phase 4-5: model, orchestrate, serve, observe]
        TR[Trino] --> DBT[dbt: staging → SCD2 dims → facts → marts]
        DAG[Dagster: assets, checks, freshness SLAs, compaction]
        STL[Streamlit]
        GRAF[Prometheus + Grafana]
    end
    PG -->|WAL| DBZ
    RP --> SS
    B & S & RT --> TR
    DAG --> DBT
    TR --> STL
    subgraph aws[Phase 6: AWS via Terraform]
        S3[(S3)] --- GLUE[Glue catalog] --- ATH[Athena]
    end
```

Iceberg tables live on **MinIO** (S3-compatible) behind an **Iceberg REST catalog** locally. On
AWS the same tables live on **S3** with the **Glue** catalog, and Athena (which is Trino) reads them.

## Layer contracts

| Layer | Grain | Write pattern | Why |
|---|---|---|---|
| Postgres `app` | current state per entity | OLTP | the source of truth for the app |
| Kafka topics | one change event per row change | append, keyed by primary key | key-based partitioning keeps per-row order |
| bronze | one row per change event | append-only | replayable, auditable, enables SCD2 and time travel |
| silver | one row per entity (current) | MERGE INTO (upsert + delete) | mirrors the source; deletes applied |
| gold | star schema + marts | dbt incremental merge | business-facing, tested |

## Phase 1 (built)

```mermaid
flowchart LR
    subgraph compose[docker compose]
        SIMC[simulator container<br/>profile: sim] -->|psycopg, 1 transaction per event| PGC[(postgres:17.12-alpine<br/>profile: core)]
    end
    MAKE[make up / seed / simulate / stats] --> compose
    TESTS[pytest integration] -->|delivery_test DB| PGC
```

### How the simulator works
A **discrete-event simulation**: a priority queue (heap) holds "what happens next, and when".
The loop pops the earliest event, advances the simulated clock to it, and runs its handler inside
**one database transaction**. The handler writes to Postgres and schedules follow-up events.

```
order_arrival ─▶ INSERT order + lines ─▶ schedules order_step(accepted, +1-4 min)
order_step(accepted) ─▶ guarded UPDATE ─▶ assign nearest idle courier ─▶ courier_move every 30 s
order_step(picked_up) ─▶ ... ─▶ order_step(delivered) ─▶ courier released
```

- **Guarded updates** (`UPDATE ... WHERE status = 'placed'`): optimistic concurrency, so a
  stale event can never move an order backwards.
- **Ports and adapters**: the engine talks to a `Repository` interface. `PostgresRepository` is the
  real one. `InMemoryRepository` makes the whole simulation unit-testable in milliseconds.
- **Deterministic**: the same seed gives the same history (tested).
- **Restart-safe**: on start it reloads in-flight orders and busy couriers from the database and
  carries on. It never lets simulated time go backwards.

Decisions and trade-offs are recorded as [ADRs](adr/).

## Phase 2 (built): change data capture

```mermaid
flowchart LR
    APP[simulator] -->|txn| PG[(Postgres<br/>publication dbz_app<br/>slot dbz_app)]
    PG -->|pgoutput stream| DBZ[Debezium task<br/>Kafka Connect]
    DBZ -->|register / look up schema| SR[(Schema Registry<br/>FULL_TRANSITIVE per subject)]
    DBZ -->|Avro, key = primary key| T[[cdc.app.TABLE<br/>3 partitions, 24 h]]
    DBZ -->|offsets: last LSN| OFF[[_connect_offsets]]
    DBZ -->|every 10 s| HB[(cdc.heartbeat)]
    C[/"contracts/*.yaml"/] -->|check-source in CI| PG
    C -->|compatibility| SR
    T --> TOOLS[cdc tail / verify]
    T --> CON[Redpanda Console]
```

How a change travels:
1. The app commits a transaction. Postgres writes it to the WAL.
2. The `pgoutput` plugin decodes the WAL for tables in the publication and streams it over the
   replication slot `dbz_app`.
3. Debezium turns each row change into an envelope (`before`, `after`, `op`, `source.lsn`, `txId`…),
   registers its Avro schema (rejected if it breaks compatibility) and produces to
   `cdc.app.<table>`, keyed by primary key.
4. Every 5 s, Connect commits the last LSN it has produced to `_connect_offsets`. Debezium then
   *confirms* that LSN to Postgres, and Postgres can recycle older WAL.

**Guarantees:** per-key ordering (key → partition), at-least-once delivery, no loss across
restarts (proven by `make cdc-verify` after each failure drill). **Not guaranteed:** ordering
across tables or partitions. A transaction's `order_items` events can arrive before its `orders`
event, and Phase 3 must handle that.

## Phase 3 (built): streaming lakehouse

```mermaid
flowchart LR
    T[[cdc.app.TABLE<br/>Avro, 3 partitions]] -->|Kafka source<br/>maxOffsetsPerTrigger| Q1
    SR[(Schema Registry)] -.->|writer schema per id| Q1
    C[/"contracts/*.yaml"/] -.->|fields, rules| Q1
    subgraph spark[Spark driver: local 2, 1.5 GB heap]
        Q1[query cdc<br/>foreachBatch every 20 s]
        Q2[query metrics_1m]
        Q3[query metrics_15m]
    end
    Q1 -->|append + batch marker| B[(bronze.TABLE<br/>envelope as JSON)]
    Q1 -->|invalid| DLQ[[dlq.TABLE]]
    Q1 -->|invalid| QT[(bronze.quarantine)]
    Q1 -->|MERGE INTO, LSN-guarded| S[(silver.TABLE<br/>merge-on-read)]
    Q1 --> L[(silver.cdc_deletes)]
    B -->|Iceberg stream: bronze.orders| Q2 & Q3
    S -.->|zone lookup| Q2 & Q3
    Q2 & Q3 -->|MERGE windows| RT[(rt.order_metrics_*)]
    Q1 & Q2 & Q3 -->|progress, watermark, late rows| P[(rt.stream_progress)]
    subgraph storage[MinIO + Iceberg REST catalog]
        B
        QT
        S
        L
        RT
        P
        CK[(s3a://checkpoints)]
    end
    Q1 & Q2 & Q3 -.->|offsets, commits, state| CK
    CAT[iceberg-rest<br/>state in Postgres DB iceberg_catalog] -.- storage
```

How one micro-batch of the `cdc` query works (`stream/src/lakehouse/pipeline.py`):
1. Spark reads the next Kafka offsets for all `cdc.app.*` topics and writes them to the
   checkpoint's offset log *before* processing (write-ahead).
2. **Decode**: schema id from each message's 5-byte header → writer schema from the registry →
   `from_avro` per id. `before` / `after` / `source` become JSON text.
3. **Bronze**: one append per table, tagged with the query id and batch id as snapshot
   properties. A replayed batch finds its marker and skips the append.
4. **Gate**: the contract's `required`, `allowed` and `rules` as Spark SQL. Failures and
   undecodable messages → `dlq.<table>` (original bytes + reason headers) → `bronze.quarantine`.
5. **Silver**: latest change per key in the batch → drop stale events older than a recorded
   delete → `MERGE INTO` guarded by LSN → record new deletes in `silver.cdc_deletes`.
6. Spark writes the batch id to the checkpoint's commit log. Only now is the batch "done".

A crash anywhere before step 6 replays the same offsets; steps 3-5 are idempotent, so the
tables end up the same as if nothing had happened.

| Table | Grain | Written by | Mode |
|---|---|---|---|
| `bronze.<table>` (8) | one row per Kafka message (incl. tombstones) | `cdc` | append, partitioned by `days(ingested_at)` |
| `bronze.quarantine` | one row per rejected message, with `stage` and `reasons[]` | `cdc` | append |
| `silver.<table>` (8) | one row per primary key: contracted fields + `_op`, `_lsn`, `_source_ts`, Kafka position | `cdc` | MERGE, merge-on-read |
| `silver.cdc_deletes` | one row per applied delete: table, key, LSN | `cdc` | append |
| `rt.order_metrics_1m` / `_15m` | zone × event-time window | `metrics_*` | MERGE (update mode) |
| `rt.stream_progress` | one row per micro-batch per query | app main thread | append |

**Guarantees:** every Kafka offset lands exactly once in bronze or quarantine; silver equals
Postgres for every valid row, deletes included; windows are computed in event time and rows
later than the 10-minute watermark are counted. **Not guaranteed:** consistency *across* tables
at a point in time (a batch commits table by table; `order_items` can be ahead of `orders` for
a few seconds), and DLQ topics are at-least-once.

**Maintenance runs next to the stream.** `lake maintain` (a second, short-lived Spark) compacts
files, rewrites delete files and expires snapshots while the queries keep committing. Iceberg's
optimistic concurrency can then refuse a MERGE whose input files were just compacted; the app
retries such a MERGE (it is idempotent), so the stream keeps running.

## Phase 5a (built): monitoring the CDC path

```mermaid
flowchart LR
    subgraph src[source]
        PG[(Postgres)] --- PGX[postgres_exporter<br/>role: monitor<br/>custom SQL]
    end
    subgraph cap[capture]
        DBZ[Kafka Connect + Debezium<br/>JMX exporter javaagent :9404]
    end
    subgraph tr[transport]
        RP[[Redpanda<br/>/public_metrics :9644]]
    end
    PROM[(Prometheus<br/>15 s scrape, 2 d retention)]
    PGX -->|cdc_slot_*, cdc_wal_*, cdc_heartbeat_*| PROM
    DBZ -->|kafka_connect_*, debezium_metrics_*, jvm_*| PROM
    RP -->|redpanda_kafka_*| PROM
    PROM --> GRAF[Grafana<br/>dashboard 'CDC pipeline'<br/>6 alert rules, every 20 s]
    GRAF -.->|runbook_url| RB[/docs/runbook.md/]
    FILES[/observe/: datasource, dashboard JSON, alert rules/] -->|provisioned at start| GRAF
```

| Layer | What we watch | Metric (source) | Alert |
|---|---|---|---|
| Source | WAL pinned by the slot | `cdc_slot_retained_wal_bytes` (postgres_exporter, custom SQL) | retained WAL > 256 KiB: **page** |
| Source | someone is reading the slot | `cdc_slot_active` | slot inactive / missing: ticket |
| Source | WAL write speed (time to full disk) | `rate(cdc_wal_written_bytes)` | dashboard only |
| Capture | connector and task state | `kafka_connect_connector[_task]_status{status}` (JMX exporter) | not RUNNING or Connect down: ticket |
| Capture | commit → Debezium delay | `debezium_metrics_millisecondsbehindsource` | > 30 s: ticket |
| Capture | throughput, back-pressure, heap | `kafka_connect_source_task_source_record_write_total`, `debezium_metrics_queueremainingcapacity`, `jvm_memory_used_bytes` | dashboard only |
| Transport | heartbeat delivered end to end | `redpanda_kafka_records_produced_total{redpanda_topic="cdc.cdc.heartbeat"}` | none in 2 min: **page** |
| Transport | throughput per topic, consumer lag, partition health | `redpanda_kafka_records_produced_total`, `redpanda_kafka_consumer_group_lag_sum`, `redpanda_cluster_unavailable_partitions` | lag > 100 and growing: ticket |

Design choices: [ADR 0015](adr/0015-prometheus-and-grafana-as-code.md) (Prometheus + Grafana,
everything provisioned from files), [ADR 0016](adr/0016-metric-sources-for-cdc.md) (one exporter
per layer, least-privilege `monitor` role), [ADR 0017](adr/0017-cdc-alerting-pages-vs-tickets.md)
(page on symptoms, ticket on causes). What each alert means and what to do:
[runbook](runbook.md#phase-5a-observability).

**Extension points, not built yet:** `observe/prometheus/prometheus.yml` has commented scrape
jobs for the Spark streaming driver (Phase 3: `/metrics/prometheus`) and a freshness exporter
(Phase 5b: `lakehouse_table_last_commit_timestamp_seconds{layer, table}`), the dashboard has a
collapsed placeholder row for each, and the alert file lists the rules they will add.

## Phase 6a (written, not applied): AWS footprint

```mermaid
flowchart LR
    subgraph laptop[laptop]
        SPK[Spark] & DBT[dbt-athena]
    end
    subgraph aws[AWS account, Terraform: infra/terraform]
        ROLE{{IAM role<br/>fd-lakehouse-dev-pipeline}}
        LAKE[(S3 lake bucket<br/>warehouse/bronze, silver, gold<br/>versioned, SSE-S3, TLS-only)]
        GLUE[Glue Data Catalog<br/>databases bronze, silver, gold]
        WG[Athena workgroup, engine v3<br/>1 GiB scan cap, enforced]
        RES[(S3 results bucket<br/>expires after 7 days)]
        BUD[/"Budget: $5 per month"/]
    end
    SPK & DBT -->|assume| ROLE
    SPK -->|Iceberg data + metadata| LAKE
    SPK -->|commit: UpdateTable| GLUE
    DBT -->|SQL| WG
    WG --> GLUE & LAKE
    WG -->|results| RES
```

Same tables, same names: the Glue catalog replaces the REST catalog and S3 replaces MinIO through
configuration only. Terraform owns the buckets, databases, workgroup, role and budget; Spark and
dbt own the tables ([ADR 0020](adr/0020-glue-catalog-engines-own-tables.md)). Details and the
apply → verify → destroy walkthrough: [infra/terraform/README.md](../infra/terraform/README.md).
