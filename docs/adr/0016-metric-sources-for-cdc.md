# ADR 0016: Where the CDC metrics come from

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
A CDC pipeline has three places that know different things: Postgres knows how much WAL the slot
is holding back, Debezium knows how far behind the source it is, and the broker knows what was
produced and what consumers have read. No single component sees all of it, so we need one metric
source per layer, each exposing the Prometheus text format.

## Decision
1. **Postgres → `postgres_exporter`** (`prometheuscommunity/postgres-exporter:v0.21.1`) with three
   custom queries (`observe/postgres-exporter/queries.yaml`), the same logic as `make cdc-slot`:
   - `cdc_slot_retained_wal_bytes`, `cdc_slot_unconfirmed_wal_bytes`, `cdc_slot_active`, `cdc_slot_lost`
   - `cdc_wal_written_bytes` (a counter: `rate()` is WAL throughput, hence time-to-full-disk)
   - `cdc_heartbeat_seconds_since_last`
   It logs in as **`monitor`**, created idempotently by `observe/postgres/monitoring.sql`:
   `LOGIN` + the built-in `pg_monitor` role + `SELECT` on `cdc.heartbeat`, a 5 s statement timeout
   and at most 3 connections. It cannot read app tables, write anything or replicate.
2. **Kafka Connect + Debezium → Prometheus JMX exporter javaagent** (1.7.0), baked into
   `cdc/connect/Dockerfile`, pinned and verified by SHA-256 like the Avro converter. It runs inside
   the Connect JVM and serves `:9404/metrics`. Rules in `cdc/connect/metrics.yaml` keep only what
   we use and turn the string `status` attribute into
   `kafka_connect_connector_status{status="running"} 1` (Prometheus stores numbers only).
3. **Redpanda → its own `/public_metrics`** on the admin port: throughput per topic, partition
   health, and consumer-group lag (`redpanda_kafka_consumer_group_lag_sum`). Lag metrics are off by
   default; `make observe-setup` turns them on with `rpk cluster config set
   enable_consumer_group_metrics` and refreshes them every 15 s.

## Consequences
- The jar is in its own folder, not on the Connect classpath (`/kafka/libs`, where its shaded
  dependencies could clash) and not in `/kafka/config`, which the base image declares as a VOLUME:
  Compose keeps the old volume when it recreates the container, so an edited `metrics.yaml` there
  was silently ignored (we hit this).
- The agent always runs in the Connect image, also without the `observe` profile. Cost: about
  20 MB of heap and one idle HTTP port.
- postgres_exporter's custom-query file (`--extend.query-path`) is marked deprecated upstream in
  favour of `sql_exporter`. It still works in v0.21.1 and keeps us at one exporter; if it is
  removed, the three queries move to `sql_exporter` unchanged.

## Alternatives considered
- **Polling the Kafka Connect REST API** for connector state: works, but needs a custom exporter
  and gives no Debezium internals (lag, queue capacity).
- **Jolokia** (shipped in the Debezium image): JMX over HTTP/JSON, not Prometheus format; needs a
  bridge.
- **Debezium's `ENABLE_JMX_EXPORTER` switch**: the image can load a javaagent from `/kafka/libs`
  with a config in `/kafka/config`; both locations caused the problems above.
- **Burrow / kminion** for consumer lag: dedicated lag exporters, but Redpanda already computes lag
  itself, so one less container.
- **postgres_exporter's built-in `replication_slot` collector**: gives slot LSNs but not retained
  bytes as one number, nor the heartbeat age; our names (`cdc_*`) also say what they are for.
