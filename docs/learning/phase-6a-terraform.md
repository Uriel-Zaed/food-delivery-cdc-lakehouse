# Phase 6a learning notes: Terraform, least privilege and cost guardrails on AWS

What Phase 6a teaches, why the Terraform in [`infra/terraform/`](../../infra/terraform/) is built
this way, and the interview questions it prepares you for. Unlike Phases 1 and 2, nothing here
has been applied to a real account yet: the code is checked statically (fmt, validate, tflint,
checkov), and the [walkthrough](../../infra/terraform/README.md#apply--verify--destroy) is how
you run and verify it. Prices are AWS list prices in December 2026.

## 1. What Terraform does
You describe the **desired state** ("a bucket named X, versioned, encrypted"), and Terraform works
out the API calls to get there.
- **Provider**: the plugin that knows an API (`hashicorp/aws`). Pinned (`~> 6.75`) and locked:
  `.terraform.lock.hcl` records the exact build and its hashes, so your laptop and CI run
  byte-identical provider code. Commit the lock file; upgrade on purpose (`make tf-upgrade`).
- **Resource**: something Terraform creates and owns (`aws_s3_bucket`). **Data source**:
  something it only reads (`aws_caller_identity`, used to put the account ID in bucket names and
  ARNs).
- **The graph**: references (`module.lake_bucket.id` in `glue.tf`) tell Terraform the order. It
  creates the bucket before the Glue database that points into it, and destroys in reverse.
  `depends_on` is only for dependencies Terraform can't see (the bucket policy waits for the
  public access block).

**Try it:** `make tf-validate` checks syntax, types and references with no AWS account. Break a
reference (`module.lake_bucket.idd`) and watch it fail.

## 2. State: Terraform's memory
`terraform.tfstate` maps each resource in the code to a real object (`aws_s3_bucket.this` → bucket
`fd-lakehouse-dev-lake-123…`) and stores its last known attributes. Without it, Terraform would
try to create everything again.
- **State holds secrets** (any password or key a resource returns) and account details. It is
  gitignored here and must never be committed.
- **Local state** (our default): one file on one laptop. Fine for a sandbox created and destroyed
  in one sitting. Lose the file and you must `terraform import` every resource or delete them by
  hand.
- **Remote state** (`backend.tf`, commented): an S3 bucket, versioned (to recover a corrupted
  state), encrypted, private. **Locking** stops two `apply`s from interleaving: since Terraform
  1.10 the S3 backend writes a `.tflock` object next to the state (`use_lockfile = true`), which
  replaced the old DynamoDB lock table.
- **The bootstrap problem**: the state bucket can't be managed by the state stored in it. Create it
  once, by hand or in a separate tiny root module, then `terraform init -migrate-state`.
- **Drift**: someone changes a resource in the console. The next `plan` refreshes state from AWS
  and shows the change Terraform would make to undo it.
- **Refactoring without destroying**: renaming a resource in code looks like "delete old, create
  new". A `moved { from = … to = … }` block (or `terraform state mv`) tells Terraform it is the
  same object.

## 3. plan and apply
`make tf-plan` refreshes state, diffs it with the code and saves the result to `tfplan`.
`make tf-apply` applies **exactly that file**: nothing that changed between your review and the
apply gets in. Read the symbols:

| Symbol | Meaning | Watch for |
|---|---|---|
| `+` | create | cost |
| `~` | update in place | usually safe |
| `-/+` | destroy and recreate | **data loss** on a bucket or a database |
| `-` | destroy | was it meant? |

Some attribute changes force replacement: renaming a bucket (`project`, `env`, the account ID)
means a new, empty bucket. Real projects add `lifecycle { prevent_destroy = true }` to stateful
resources. We don't, because this sandbox must be destroyable with one command; that trade-off is
deliberate (`force_destroy_buckets`).

## 4. Modules: when, and when not
A module is a function: inputs (variables), body (resources), return values (outputs). Use one
when a pattern **repeats** and has **invariants** worth enforcing once. Here that is
`modules/secure-bucket`: both buckets must be private, encrypted, TLS-only and lifecycle-managed,
and a module makes "a bucket without TLS enforcement" impossible to write by accident.

Everything else is flat, one file per concern (`iam.tf`, `athena.tf`…). There is one environment
and one of each thing, so wrapping them in modules would add indirection with nothing to reuse.
The usual mistake is the opposite: a module per resource, ten layers of variables passed through,
and nobody can find where the bucket policy is set. (A second environment would be a second root
folder or workspace calling the same code with different variables.)

**Variables with validation** fail at `plan`, before any API call: a bucket-unsafe `project`
name, a budget over $100, an Athena cap under Athena's 10 MB minimum, an `owner` tag that is an
email address. `budget_alert_email` has **no default**: Terraform refuses to plan without it, so
nobody's address ends up in git.

## 5. Least privilege, concretely
IAM decides every request in this order: an explicit **Deny** anywhere wins; otherwise an
**Allow** is needed; otherwise it is denied (implicit deny). Identity policies (on the role) and
resource policies (on the bucket) are both evaluated.

Our pipeline role (`iam.tf`), statement by statement:

| Sid | Grants | Why exactly this |
|---|---|---|
| `LakeListWarehousePrefix` | `s3:ListBucket` on the lake, **only** with `s3:prefix` under `warehouse/` | Iceberg reads paths from metadata; listing is for orphan-file cleanup and Athena `OPTIMIZE`/`VACUUM` |
| `LakeBucketLocation` | `s3:GetBucketLocation` | clients find the bucket's region |
| `LakeReadWriteTableFiles` | Get/Put/DeleteObject + multipart cleanup on `warehouse/*` | writing data, delete files and metadata; snapshot expiry and compaction **delete** files |
| `AthenaResultsBucket` / `AthenaResultsObjects` | list + read/write `results/*` | Athena writes results *with the caller's permissions* |
| `GlueReadLakehouseDatabases` | Get database(s)/table(s) on the catalog, the 3 databases, their tables | resolve `silver.orders` to its metadata file. Glue checks **every ancestor**, so the catalog ARN is always needed |
| `GlueWriteLakehouseTables` | Create/Update/Delete table | every Iceberg commit is an `UpdateTable`. No `CreateDatabase`: databases are Terraform's job |
| `AthenaQueryInLakehouseWorkgroup` | start/stop/get queries in **one** workgroup | the scan cap can't be bypassed via the `primary` workgroup |
| `AthenaDefaultDataCatalog` | `GetDataCatalog` on `AwsDataCatalog` | dbt-athena looks it up |

How you get there in practice: start narrow, run the real workload, and when something fails with
`AccessDenied`, the error names the action and resource. Add **that** action, never `s3:*`.
IAM Access Analyzer can also generate a policy from what CloudTrail saw a role do.

Other least-privilege choices: a **role, not a user** (credentials expire after an hour, no
access keys on a laptop), the TLS-only **bucket policy** (a Deny that even admins can't bypass
over plain HTTP), and **ACLs disabled**, so IAM and the bucket policy are the only way in.

## 6. Cost guardrails: prevent, detect, clean up
| Layer | Guardrail | Stops |
|---|---|---|
| Prevent | nothing billed by the hour (no EC2, NAT, EMR) | the classic "forgot it running" bill |
| Prevent | Athena `bytes_scanned_cutoff_per_query` = 1 GiB, enforced | the $5,000 query |
| Prevent | lifecycle: abort multipart after 1 day, old versions after 7, results after 7 | storage that grows invisibly |
| Prevent | SSE-S3, not KMS | per-request KMS charges |
| Detect | $5 budget: 50/80/100% actual, 100% forecast | everything else, hours later |
| Detect | tags (`project`, `cost-center`) + activated cost allocation tags | "what is this charge?" |
| Clean up | `make tf-destroy`, `force_destroy` | the bill after the demo |

**Athena math.** $5 per TB scanned, 10 MB minimum per query. A `SELECT *` over 1 TB costs $5;
the 1 GiB cap makes the worst case about half a cent. Iceberg helps on its own: partition pruning
and column statistics in manifests let Athena skip files, and Parquet means only the selected
columns are read.

**S3 request math, the surprise.** Storage for this project is cents. Requests are not: a stream
committing every 60 s to 8 tables writes ~4 objects per commit (data file, manifest, manifest
list, `metadata.json`): 8 × 4 × 1,440 ≈ 46k PUTs a day, ≈ $7 a month at $0.005 per 1,000. The
trigger interval is a cost knob, and small files are a cost *and* a read-performance problem
(compaction, Phase 3/4).

**Budgets alert, they don't block**, and AWS billing data lags by hours. That is why the
preventive layer matters more.

## 7. Static checks: what each catches
| Tool | Catches | Example |
|---|---|---|
| `terraform fmt -check` | formatting drift | reviewers read logic, not whitespace |
| `terraform validate` | syntax, types, missing references, invalid blocks | a typo in a module output |
| tflint (+ AWS ruleset) | values AWS would reject, unused declarations, conventions | a nonexistent instance type |
| checkov | security misconfigurations | a bucket without encryption or public access block |

checkov flagged five things on the first run. One was fixed (it wanted the multipart-abort action
in the same lifecycle rule as the expirations); four are **skipped with the reason written next to
the resource**: access logging, cross-region replication, KMS and event notifications cost money
or need consumers this sandbox doesn't have. A skip with a reason is a decision; a silenced
scanner is a hidden one.

None of these can tell you the IAM policy is sufficient, that bucket names are free, or that an
Organization SCP allows the actions. Only `plan` and `apply` against an account can.

## Interview questions this phase prepares you for

**"Deploy this on AWS. What does it cost?"**
Storage on S3 with Iceberg, Glue as the catalog, Athena for SQL, all serverless and billed per
use. Roughly $1 a month idle-to-light: storage cents, requests under a dollar, Athena a few cents
with a per-query scan cap. The trap is S3 requests from streaming commits (≈$7/month at a 1-minute
trigger on 8 tables), so pick the trigger interval and compact small files. Running Spark itself
in AWS (EMR Serverless, Glue jobs) adds per-vCPU-hour cost; that is the line that grows with
scale, and it belongs in a scaling plan, not a sandbox.

**"How do you stop an expensive Athena query?"**
Before it runs: a workgroup with `bytes_scanned_cutoff_per_query` and
`enforce_workgroup_configuration`, so clients can't override it, plus IAM that only allows that
workgroup. In the data: partitioning, Parquet/Iceberg statistics so the engine skips files, and
no `SELECT *` on wide tables. After the fact: CloudWatch metrics on scanned bytes per workgroup
and a budget alarm. Mention that the per-query cap doesn't limit how *many* queries run.

**"How do you manage Terraform state in a team?"**
Remote state in a versioned, encrypted, private S3 bucket, with locking (native S3 lock files
since Terraform 1.10; a DynamoDB table before that). One state per environment (separate keys or
folders), so a dev apply can't touch prod. Applies go through CI with a reviewed saved plan, not
from laptops. State is sensitive: restrict who can read the bucket. Refactors use `moved` blocks
or `state mv`, never hand-editing the JSON. The state bucket is bootstrapped once, outside the
state it stores.

**"Why not create the Iceberg tables in Terraform?"**
The schema belongs to the code that writes the table and changes with it. And Iceberg updates
the Glue table's `metadata_location` on every commit, so Terraform would see drift on every plan
and could roll a table back to an old snapshot on apply. Terraform owns the containers
(databases, buckets, permissions); engines own the tables.

**"SSE-S3 or SSE-KMS?"**
SSE-S3 is free and invisible. SSE-KMS adds a key fee and per-request charges (reduced by S3
Bucket Keys) and requires `kms:Decrypt` for every reader. You pay that for per-key access
control, a CloudTrail record of every use, and the ability to cut off all access by disabling
the key. Regulated data: KMS. A portfolio sandbox: SSE-S3.

**"IAM user or role for a pipeline?"**
A role: temporary credentials that expire, assumed by whatever runs the job (a person locally, an
EMR or ECS task role in AWS). Users have long-lived access keys, which leak through laptops,
logs and git.

**"`terraform plan` shows `-/+` on your data bucket. What do you do?"**
Stop. Find which attribute forces replacement (the plan marks it), usually a renamed resource or
a changed name. Fix the code, or use a `moved` block if it was a refactor. For stateful resources
in production, `prevent_destroy` turns this into an error instead of a decision made under time
pressure.

**"Two engineers run `terraform apply` at the same time. What happens?"**
With locking, the second waits or fails with a lock error. Without it, both read the same state
and write conflicting results: duplicated or orphaned resources and a state file that no longer
matches reality. That is why remote state always comes with locking.
