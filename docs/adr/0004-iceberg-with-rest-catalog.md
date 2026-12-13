# ADR 0004: Apache Iceberg with a REST catalog

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
The lakehouse needs ACID tables on object storage with row-level updates and deletes, schema
evolution and time travel, readable by more than one engine (Spark writes, Trino reads).

## Decision
Use **Apache Iceberg** (format v2) on **MinIO** locally, behind an **Iceberg REST catalog**. On AWS
the catalog becomes **Glue** and storage becomes S3, with configuration changes only.

## Consequences
- Engines don't own the tables: Spark, Trino and Athena all read the same tables.
- Row-level deletes (position/equality delete files) make CDC deletes cheap to write, and compaction is needed to keep reads fast. That is a deliberate learning point.
- Snapshots give time travel ("what did this order look like before it was deleted?").

## Alternatives considered
- **Delta Lake**: excellent with Spark/Databricks, but less engine-neutral outside that ecosystem.
- **Apache Hudi**: strong for CDC upserts, but a smaller ecosystem and more tuning knobs.
- **Plain Parquet**: no ACID, no deletes, no time travel.
