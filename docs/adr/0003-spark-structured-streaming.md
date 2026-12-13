# ADR 0003: Spark Structured Streaming instead of Flink

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
The streaming layer must apply CDC (upserts and deletes) to Iceberg, compute windowed real-time
metrics with watermarks, and run Iceberg maintenance.

## Decision
Use **Spark Structured Streaming** (PySpark) with micro-batches, a `foreachBatch` MERGE INTO for
silver, and native windowing with watermarks for real-time metrics.

## Consequences
- Spark has the most complete Iceberg support: `MERGE INTO`, `rewrite_data_files`, `expire_snapshots` and time travel, all in Spark SQL.
- Existing DataFrame experience moves the learning effort to streaming semantics (event time, watermarks, checkpoints, idempotent sinks).
- Latency is seconds (micro-batch), not milliseconds. That is fine for delivery metrics.
- It is a heavy JVM, so it runs with `local[2]` and a 1.5 GB driver, in its own Compose profile.

## Alternatives considered
- **Apache Flink**: true per-event streaming and a strong CV keyword. But Flink cannot run `MERGE INTO` on Iceberg (silver merges would move to Trino), and PyFlink on Apple Silicon costs setup time. Revisit as a stretch goal.
