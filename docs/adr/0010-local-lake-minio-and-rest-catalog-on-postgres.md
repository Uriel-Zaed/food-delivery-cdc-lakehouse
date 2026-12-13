# ADR 0010: Local lake storage and catalog: MinIO, and the Iceberg REST catalog on Postgres

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Iceberg needs two things: object storage for data and metadata files, and a **catalog** that
maps a table name to its current `metadata.json` and swaps that pointer atomically on commit
(that swap is what makes concurrent writers safe). ADR 0004 chose a REST catalog. Locally it
has to fit in a few hundred MB, and it should behave like S3 + Glue on AWS (Phase 6).

Two facts shaped the choice in December 2026:
- MinIO stopped publishing community Docker images in 2025 (`minio/minio` and
  `quay.io/minio/minio` no longer resolve).
- The reference REST server, `apache/iceberg-rest-fixture`, wraps a JDBC catalog and ships only
  the SQLite driver.

## Decision
- **Storage:** MinIO built from source by Chainguard (`cgr.dev/chainguard/minio`), pinned by
  digest. The image also contains `mc`, so a one-shot `minio-init` creates the `warehouse` and
  `checkpoints` buckets.
- **Catalog:** `apache/iceberg-rest-fixture:1.10.1` (pinned by digest) plus the PostgreSQL JDBC
  driver (pinned version, sha256 checked at build), storing catalog state in a separate
  database, `iceberg_catalog`, owned by a separate role, `iceberg`, in the existing Postgres.
- Spark uses Iceberg's `S3FileIO` for table files and Hadoop's S3A for streaming checkpoints.

## Consequences
- No new database container: the catalog costs one database in a Postgres we already run.
- The `iceberg` role can't read the app schema, and Debezium only captures the `app` schema, so
  catalog commits never show up as CDC events.
- The fixture is the project's *reference* implementation, used by Iceberg's own tests. It has
  no auth and no multi-tenant warehouses. Fine for a laptop, not for production (that's what
  Glue is for in Phase 6, or Polaris / Lakekeeper if we needed a self-hosted catalog).
- Chainguard's free tier only offers `latest`; pinning by digest keeps builds reproducible, and
  an upgrade is a deliberate digest change.

## Alternatives considered
- **Hadoop catalog on MinIO** (metadata pointers as files): no server, but S3 has no atomic
  rename, so concurrent commits are unsafe; Trino (Phase 4) also prefers a real catalog.
- **Nessie / Polaris / Lakekeeper**: real catalogs with branches or auth; each is another
  JVM or service with its own bootstrap. More than this phase needs.
- **SQLite inside the fixture**: catalog state would live in the container and vanish on recreate.
- **Other S3 servers (SeaweedFS, RustFS, Garage)**: viable, but MinIO is what most tutorials,
  docs and interviewers assume.
