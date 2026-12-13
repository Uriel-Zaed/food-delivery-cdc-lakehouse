# ADR 0018: A minimal AWS footprint, managed by Terraform run from Docker

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
Phase 6 shows the lakehouse running on a real cloud, with infrastructure as code and cost
control. This is a personal portfolio account: it must cost a few dollars a month at most, be
fully removable, and not require installing tools on the laptop. Everything else in the repo
already runs from Docker.

## Decision
- **Scope: S3 + Glue Data Catalog + Athena + one IAM role + an AWS Budgets alarm.** No compute in
  AWS (no EMR, EC2, Glue jobs, VPC or NAT gateway): Spark and dbt keep running locally and talk to
  AWS. Athena is Trino-based, so the dbt models written for Trino in Phase 4 run there with the
  same SQL; Glue replaces the local Iceberg REST catalog through configuration only (ADR 0004).
- **Terraform**, pinned (`~> 1.17.0`, AWS provider `~> 6.75`, lock file with hashes for Linux and
  macOS), run from the `hashicorp/terraform:1.17.3` image through `make` targets. tflint and
  checkov run from pinned images too.
- **Layout: a flat root module split by concern, plus one local module** (`secure-bucket`) for
  the only repeated pattern. Modules are for reuse and enforced invariants; there is one
  environment and one of everything else here, so more modules would only add indirection.
- **State: local by default**, with a documented S3 backend using native S3 locking
  (`use_lockfile`, Terraform ≥ 1.10, no DynamoDB table) for when there is a team or CI applying.
- **CI runs static checks only** (fmt, validate, tflint, checkov). It holds no AWS credentials;
  `plan` / `apply` / `destroy` run with the owner's credentials.
- **A $5/month account-wide budget** with alerts at 50%, 80%, 100% actual and 100% forecast. The
  alert email is a required variable with no default, so no address is committed.

## Consequences
- An idle deployment costs about $1/month; `terraform destroy` takes it to $0.
- Local state lives on one laptop: lose it and the resources must be imported or deleted by hand.
  Acceptable for a sandbox that is created and destroyed in one sitting; the S3 backend fixes it.
- No credentials in CI means CI cannot detect drift or IAM gaps. The README lists what only a
  real account can prove.
- Budgets alert, they don't stop spending, and lag by hours. The real limits are preventive (the
  Athena scan cap, lifecycle rules, no hourly-billed resources): see ADR 0019 and 0020.

## Alternatives considered
- **EMR Serverless / Glue jobs for Spark, MWAA or ECS for Dagster**: the realistic production
  shape, but hourly or per-vCPU billing breaks the $5 budget. They belong in the Phase 6 scaling design doc,
  not in this account.
- **S3 Tables (managed Iceberg)**: less to operate (automatic compaction), but newer, priced per
  object and per compaction, and hides exactly the mechanics this project exists to learn.
- **AWS CDK / Pulumi**: real languages instead of HCL; Terraform is what most data platform job
  descriptions ask for and has the largest module and provider ecosystem.
- **Terraform installed with Homebrew**: one more tool to keep in sync with CI's version. The
  Docker image is the same binary everywhere.
- **Remote state from day one**: needs a bootstrap bucket that outlives `terraform destroy`, so
  the account never returns to $0 and empty. Kept as a documented switch.
