# ADR 0020: Glue as the Iceberg catalog on AWS; Terraform owns databases, engines own tables; Athena scan cap

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Locally the Iceberg tables live behind a REST catalog. On AWS we need a catalog that Spark and
Athena both understand, a decision about which tool creates tables, and protection against a
query that scans far more than intended (Athena bills $5 per TB scanned).

## Decision
- **The Glue Data Catalog is the Iceberg catalog on AWS.** Spark uses Iceberg's `GlueCatalog`
  (`type=glue`), Athena reads Glue natively, and dbt-athena goes through Athena. Every Iceberg
  commit is a Glue `UpdateTable` that swaps the table's `metadata_location`, guarded by the table
  version (optimistic concurrency), so no separate lock table is needed.
- **Terraform creates the `bronze`, `silver` and `gold` databases and never the tables.** Table
  schemas belong to the code that writes them (Spark jobs, dbt models, data contracts) and change
  with it. And Iceberg changes `metadata_location` on every commit: a Terraform-managed table
  would show drift on every plan, and an apply could point the table back at an old snapshot,
  silently rolling back data.
- **Database names match the local namespaces** (`bronze`, `silver`, `gold`), so SQL and model
  names are identical in both environments.
- **One Athena workgroup, engine v3, with `enforce_workgroup_configuration = true`**: results go
  to the results bucket, SSE-S3 encrypted, and **every query is cancelled once it has scanned
  `bytes_scanned_cutoff_per_query` (default 1 GiB ≈ $0.005)**. Enforcement means clients cannot
  override these settings, and the pipeline role can only run queries in this workgroup.

## Consequences
- A runaway query costs at most the cap. A legitimately large query fails and someone raises the
  cap on purpose, in a reviewed change.
- The per-query cap does not bound the *number* of queries: a loop of capped queries still adds
  up. The budget covers that, and a CloudWatch alarm on the workgroup's `ProcessedBytes` metric
  (published because `publish_cloudwatch_metrics_enabled` is on) would catch it sooner.
- Tables are not in Terraform state, so `terraform destroy` removes them only because deleting a
  Glue database deletes its tables, and `force_destroy` empties the bucket.
- Lake Formation is not used: access is plain IAM. Turning Lake Formation on later changes how
  Glue permissions are evaluated, and the role would need grants there.

## Alternatives considered
- **Keep a REST catalog on AWS** (self-hosted, or S3 Tables' Iceberg REST endpoint): one catalog
  API everywhere, but a service to run, or a managed product that hides compaction.
- **Terraform-managed Iceberg tables (`aws_glue_catalog_table` with `open_table_format_input`)**:
  declarative schemas, at the cost of drift on every commit and two owners for one schema.
- **No scan cap, rely on the budget**: the budget emails you hours after the money is spent.
