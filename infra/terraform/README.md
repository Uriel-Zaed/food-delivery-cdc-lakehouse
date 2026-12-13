# AWS infrastructure (Phase 6a): S3 + Glue + Athena with Terraform

The smallest AWS footprint that can host this lakehouse: Iceberg tables on **S3**, the
**Glue Data Catalog** in place of the local Iceberg REST catalog, **Athena** (Trino-based) in place
of local Trino, one **least-privilege IAM role** for the pipeline, and an **AWS Budgets** alarm.
No compute runs in AWS: Spark and dbt still run on your laptop and talk to AWS, so an idle
account costs cents. `terraform destroy` takes it back to $0.

> **Status: written and statically checked, not applied.** `fmt`, `validate`, `tflint` and
> `checkov` pass in CI. Nothing here has been run against a real AWS account yet: the
> [walkthrough](#apply--verify--destroy) is how you do that, and
> [what only a real account can prove](#what-only-a-real-aws-account-can-prove) lists what to check.

Why these choices: [ADR 0018](../../docs/adr/0018-minimal-aws-footprint-with-terraform.md) (scope,
tooling, layout, state), [ADR 0019](../../docs/adr/0019-lake-storage-security-and-cost-controls.md)
(encryption, buckets, IAM, lifecycle), [ADR 0020](../../docs/adr/0020-glue-catalog-engines-own-tables.md)
(Glue, who owns tables, the Athena scan cap). Concepts and interview prep:
[learning notes](../../docs/learning/phase-6a-terraform.md).

## What gets created (21 resources)

| Resource | Name (env `dev`) | Why |
|---|---|---|
| S3 bucket + ownership, public access block, SSE-S3, versioning, TLS-only policy, lifecycle (7) | `fd-lakehouse-dev-lake-<account-id>` | Iceberg tables under `warehouse/<layer>/` |
| S3 bucket + the same hardening minus versioning (6) | `fd-lakehouse-dev-athena-results-<account-id>` | Athena result files, deleted after 7 days |
| Glue databases (3) | `bronze`, `silver`, `gold` | Iceberg namespaces, same names as locally |
| Athena workgroup (1) | `fd-lakehouse-dev` | engine v3, enforced results location and encryption, **1 GiB scan cap per query** |
| IAM role, policy, attachment (3) | `fd-lakehouse-dev-pipeline` | what Spark and dbt assume |
| AWS Budgets budget (1) | `fd-lakehouse-dev-monthly-cost` | $5/month, email at 50/80/100% actual and 100% forecast |

Every taggable resource carries `project`, `env`, `owner`, `cost-center`, `managed-by` and `repo`
(provider `default_tags`). **Not** created: Iceberg tables (Spark and dbt create them, see
ADR 0020), VPCs, NAT gateways, EC2, EMR, Glue jobs, KMS keys: nothing that bills by the hour.

## Layout

```
versions.tf      Terraform ~> 1.17.0, AWS provider ~> 6.75 (exact build + hashes in .terraform.lock.hcl)
providers.tf     region, default tags, caller identity / partition / region lookups
backend.tf       local state (default) + a commented S3 backend with native locking
variables.tf     inputs with validation; budget_alert_email is required and has no default
locals.tf        naming, tags, layer list
s3.tf            the two buckets, via modules/secure-bucket
glue.tf          bronze / silver / gold databases
athena.tf        the workgroup and its guard rails
iam.tf           the pipeline role and its policy, one commented statement per purpose
budgets.tf       the $5 budget
outputs.tf       what Spark / Trino / dbt need
modules/secure-bucket/   private, encrypted, TLS-only bucket with lifecycle rules (used twice)
```

A flat root module split by concern, plus **one** local module for the only pattern that repeats
(a hardened bucket). More modules would add indirection with nothing to reuse: there is one
environment and one of everything else. See ADR 0018.

## Commands

Everything runs through `make` from the repo root, using pinned Docker images
(`hashicorp/terraform:1.17.3`, `ghcr.io/terraform-linters/tflint:v0.66.0`,
`bridgecrew/checkov:3.4.15`). Nothing is installed on your machine.

| Target | Talks to AWS? | What it does |
|---|---|---|
| `make tf-fmt` / `tf-fmt-check` | no | format / check formatting |
| `make tf-validate` | no | `init -backend=false` + `validate`: syntax, types, references |
| `make tf-lint` | no | tflint (AWS ruleset) + checkov (security misconfigurations) |
| `make tf-plan` | **yes, read-only** | refresh and diff against your account, save `tfplan` |
| `make tf-apply` | **yes, creates resources** | apply exactly the saved `tfplan` |
| `make tf-output` | yes (reads state) | print bucket names, workgroup, role ARN |
| `make tf-destroy` | **yes, deletes everything** | back to $0 |
| `make tf-upgrade` | no (downloads providers) | upgrade within the pinned range, re-lock hashes |

CI runs the first three only. It has no AWS credentials on purpose.

## Apply → verify → destroy

### 0. Prerequisites (one time)
- An AWS account, and an IAM identity that can create these resources (an admin user or an
  IAM Identity Center admin role). **Not the root user.**
- Credentials in `~/.aws` under a profile, e.g. `fd-admin`. You don't need the AWS CLI installed:
  write `~/.aws/credentials` by hand, or use the CLI from Docker:
  ```bash
  docker run --rm -it -v ~/.aws:/root/.aws amazon/aws-cli:2.43.7 configure --profile fd-admin
  ```
  For the checks below, the same image works as a throwaway `aws` command:
  ```bash
  aws() { docker run --rm -i -v ~/.aws:/root/.aws:ro -e AWS_PROFILE amazon/aws-cli:2.43.7 "$@"; }
  ```

### 1. Configure
```bash
cp infra/terraform/terraform.tfvars.example infra/terraform/terraform.tfvars   # gitignored
# edit it: budget_alert_email = "<your address>"; optionally aws_region
```

### 2. Plan, read it, apply
```bash
export AWS_PROFILE=fd-admin
make tf-plan     # expect: Plan: 21 to add, 0 to change, 0 to destroy.
make tf-apply    # applies exactly what you just read
make tf-output   # note pipeline_role_arn, lake_bucket, athena_workgroup
```
Read the plan before applying: every `+` is something you will pay for or depend on. On later
plans, **`-/+` (replace) on a bucket means its data will be deleted**.

### 3. Set up the pipeline profile
Add to `~/.aws/config` (role ARN from `make tf-output`):
```ini
[profile fd-pipeline]
role_arn       = arn:aws:iam::<account-id>:role/fd-lakehouse-dev-pipeline
source_profile = fd-admin
region         = eu-west-1
```
Spark, dbt and the checks below use `AWS_PROFILE=fd-pipeline`: short-lived credentials from the
role, never your admin keys.

### 4. Verify
Run as the **pipeline role** (`export AWS_PROFILE=fd-pipeline`) unless noted. Each check proves
one claim in this README.

| Claim | Check | Expected |
|---|---|---|
| Role can be assumed | `aws sts get-caller-identity` | ARN `...:assumed-role/fd-lakehouse-dev-pipeline/...` |
| Role can query in the workgroup and create Iceberg tables in `bronze` | Athena console (workgroup `fd-lakehouse-dev`) or `aws athena start-query-execution --work-group fd-lakehouse-dev --query-string "CREATE TABLE bronze.smoke WITH (table_type='ICEBERG', location='s3://<lake_bucket>/warehouse/bronze/smoke/', is_external=false) AS SELECT 1 AS id"` | `SUCCEEDED`; `SELECT * FROM bronze.smoke` returns 1 row |
| Results land in the results bucket, encrypted | `aws s3 ls s3://<athena_results_bucket>/results/` | `.csv` + `.metadata` files |
| **Scan cap** stops big queries | as admin: set `athena_bytes_scanned_cutoff = 10485760` (10 MB), plan + apply. As the role: `CREATE TABLE bronze.big WITH (table_type='ICEBERG', location='s3://<lake_bucket>/warehouse/bronze/big/', is_external=false) AS SELECT x, CAST(uuid() AS varchar) AS u FROM UNNEST(sequence(1, 3000000)) AS t(x)`, then `SELECT count(DISTINCT u) FROM bronze.big` | the SELECT is cancelled with a "bytes scanned limit exceeded" error. Set the cap back afterwards |
| Role **cannot** write outside `warehouse/` | `echo x \| aws s3 cp - s3://<lake_bucket>/other/x` | `AccessDenied` |
| Role **cannot** create databases | `aws glue create-database --database-input Name=scratch` | `AccessDeniedException` |
| Role **cannot** bypass the scan cap with another workgroup | `aws athena start-query-execution --work-group primary --query-string "SELECT 1"` | `AccessDeniedException` |
| No plain HTTP | (bucket policy) `aws s3api get-bucket-policy --bucket <lake_bucket>` as admin | `DenyInsecureTransport` and `DenyOldTls` statements |
| Public access blocked | `aws s3api get-public-access-block --bucket <lake_bucket>` as admin | all four flags `true` |
| Budget exists | `aws budgets describe-budgets --account-id <account-id>` as admin | `fd-lakehouse-dev-monthly-cost`, 5.0 USD, 4 notifications |
| Drift-free | `make tf-plan` as admin | `No changes.` |

Clean up the test tables: `DROP TABLE bronze.smoke` and `DROP TABLE bronze.big` (Athena deletes
the Iceberg files too).

**Cost allocation tags** (one-time, console only): Billing → Cost allocation tags → activate
`project` and `cost-center`. Tags appear there up to 24 h after the first tagged resource exists,
and Cost Explorer only groups by them from activation onwards.

### 5. Destroy
```bash
AWS_PROFILE=fd-admin make tf-destroy    # type "yes"
```
`force_destroy_buckets = true` (the default) lets Terraform empty the buckets, every object
version included, and deleting a Glue database deletes the tables Spark/dbt created in it. Check
nothing is left: Resource Groups → Tag Editor → search all regions for tag `project = fd-lakehouse`
should return nothing. Charges already incurred this month still show in Cost Explorer.

## Switching Spark, Trino and dbt from MinIO + REST catalog to S3 + Glue

Only configuration changes, which is the point of Iceberg + a shared catalog (ADR 0004). The
Phase 3/4 code that uses these settings is being built; the keys below are the standard Iceberg,
Trino and dbt-athena settings to swap.

**Spark** (Iceberg runtime + `iceberg-aws-bundle` jars on the classpath):
| Setting | Local (MinIO + REST) | AWS (S3 + Glue) |
|---|---|---|
| `spark.sql.catalog.lake` | `org.apache.iceberg.spark.SparkCatalog` | same |
| `spark.sql.catalog.lake.type` | `rest` | `glue` |
| `spark.sql.catalog.lake.uri` | `http://iceberg-rest:8181` | remove |
| `spark.sql.catalog.lake.warehouse` | `s3://warehouse/` | `warehouse_uri` output, `s3://<lake_bucket>/warehouse` |
| `spark.sql.catalog.lake.io-impl` | `org.apache.iceberg.aws.s3.S3FileIO` | same |
| `spark.sql.catalog.lake.s3.endpoint` / `s3.path-style-access` | `http://minio:9000` / `true` | remove |
| credentials | MinIO keys | `AWS_PROFILE=fd-pipeline` (default AWS credential chain) |

Commits become Glue `UpdateTable` calls with optimistic locking on the table version, so two
writers cannot both win; no DynamoDB lock table is needed.

**Trino → Athena.** Ad-hoc SQL moves to the Athena console or API in workgroup
`fd-lakehouse-dev`. Athena engine v3 is Trino-based, so queries carry over. (Running your own
Trino against AWS instead would mean `iceberg.catalog.type=glue`, `hive.metastore.glue.region`,
`fs.native-s3.enabled=true` and `s3.region` in the Iceberg catalog file, and dropping the
`s3.endpoint` / path-style settings.)

**dbt:** swap the `dbt-trino` adapter for `dbt-athena` with a profile like:
```yaml
lakehouse:
  target: aws
  outputs:
    aws:
      type: athena
      database: awsdatacatalog          # the Glue Data Catalog
      schema: gold
      region_name: eu-west-1            # aws_region output
      work_group: fd-lakehouse-dev      # athena_workgroup output: scan cap applies to dbt too
      s3_staging_dir: s3://<athena_results_bucket>/results/   # athena_results_uri output
      s3_data_dir: s3://<lake_bucket>/warehouse/              # tables land under warehouse/
      aws_profile_name: fd-pipeline
```
Models set `table_type='iceberg'`. The SQL is the same Trino dialect; what can differ is
adapter-specific config (incremental strategies, table properties), so expect small macro
changes rather than rewrites.

## Expected monthly cost

Prices: eu-west-1 / us-east-1 list prices, December 2026, no free tier assumed. Check the
[AWS Pricing Calculator](https://calculator.aws/) before relying on them.

| Item | Unit price | Assumption | Per month |
|---|---|---|---|
| S3 Standard storage | $0.023 / GB-month | 5 GB of Iceberg data (the simulator writes far less) + 30% old versions | $0.15 |
| S3 PUT/LIST requests | $0.005 / 1,000 | 100k: a few hours of streaming demos + dbt runs | $0.50 |
| S3 GET requests | $0.0004 / 1,000 | 1M: Athena and Spark reads | $0.40 |
| Athena | $5 / TB scanned, 10 MB minimum per query | 500 queries × 20 MB average = 10 GB | $0.05 |
| Glue Data Catalog | first 1M objects and 1M requests / month free | ~100 tables, ~100k requests | $0.00 |
| AWS Budgets | budgets without actions are free | 1 budget | $0.00 |
| IAM, CloudWatch Athena metrics | free | | $0.00 |
| **Total** | | | **≈ $1.10** |

**The trap is requests, not storage.** A Spark stream committing every 60 s to 8 tables writes at
least a data file, a manifest, a manifest list and a `metadata.json` per commit: about
8 × 4 × 1,440 ≈ 46k PUTs a day, ≈ $7 a month in PUTs alone, plus thousands of small files to
compact. Running the stream 24/7 against S3 would blow the $5 budget; a 5-minute trigger or
demo-only sessions keep it near $1. The budget alarm exists to catch exactly this.

What it would take to exceed $5: streaming 24/7 at a 1-minute trigger (above), or ~1 TB scanned
in Athena, which the 1 GiB cap makes take about a thousand capped queries.

## What only a real AWS account can prove

`validate`, `tflint` and `checkov` check structure, types and known misconfigurations. They
cannot check:
- **Plan and apply succeed**: names are free (bucket names are global), service quotas, and the
  account's Organization SCPs allow these actions.
- **The IAM policy is sufficient**: every action Spark's Iceberg `GlueCatalog`, Athena and
  dbt-athena call is in the policy. If a tool fails with `AccessDenied`, the error names the
  missing action and resource: add that specific action to the matching statement in `iam.tf`,
  never a wildcard. IAM Access Analyzer can generate a policy from CloudTrail activity to
  compare against. `glue:GetDatabases` in particular is granted on the catalog and the three
  databases only; check that listing schemas in Spark and dbt works with that.
- **The IAM policy is not too broad**: the negative checks in the table above.
- **The scan cap triggers**: the 10 MB experiment above.
- **Budget emails arrive** (spam folders included). AWS sends them hours after the spend: billing
  data refreshes a few times a day.
- **`terraform destroy` leaves nothing behind** and the next month's bill is $0.
