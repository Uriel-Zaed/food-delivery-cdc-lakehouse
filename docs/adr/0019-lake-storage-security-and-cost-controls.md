# ADR 0019: Lake storage: SSE-S3, two hardened buckets, lifecycle rules, one least-privilege role

- **Status:** Accepted
- **Date:** 2026-12-13

## Context
The lake bucket holds every table; Athena needs somewhere to write query results. Both must be
private and encrypted, and must not accumulate hidden costs (old versions, abandoned multipart
uploads, stale results). The pipeline needs credentials that can do its job and nothing else.

## Decision
- **Two buckets**: the lake (versioned, kept) and Athena results (unversioned, objects expire
  after 7 days). Different lifecycle and access needs are simpler as two buckets than as
  per-prefix exceptions, and a reader of results needs no access to the lake.
- **One `secure-bucket` module** applies the same hardening to both: ACLs disabled
  (`BucketOwnerEnforced`), all four public access block switches on, SSE-S3 default encryption,
  a bucket policy denying non-TLS and TLS < 1.2 requests, and one lifecycle rule: abort
  incomplete multipart uploads after 1 day, expire noncurrent versions after 7 days and remove
  expired delete markers (lake), expire objects (results).
- **SSE-S3 (AES-256, S3-managed keys), not SSE-KMS.** SSE-S3 is free. SSE-KMS with a customer
  managed key costs $1/month per key plus $0.03 per 10,000 requests (S3 Bucket Keys cut that by
  up to 99%), and every reader also needs `kms:Decrypt` in the key policy. What KMS buys is
  per-key access control, a CloudTrail entry per key use, and the ability to revoke all access by
  disabling the key. That matters for regulated data, not for a simulated food delivery app.
- **One IAM role for the pipeline**, assumed from the owner's identity (short-lived credentials,
  no access keys). Its policy names exact actions on exact resources: objects under
  `warehouse/` in the lake, `results/` in the results bucket, the three Glue databases and their
  tables, and the one Athena workgroup. No `Resource: "*"`, no service wildcards, and no
  permission to create or delete Glue databases.
- **checkov findings skipped with a reason in the code**, not silently: access logging
  (CKV_AWS_18), cross-region replication (CKV_AWS_144), KMS (CKV_AWS_145), event notifications
  (CKV2_AWS_62).

## Consequences
- Versioning gives a 7-day undo window for accidental deletes. Iceberg's snapshot expiry and
  compaction delete many files, which then sit as noncurrent versions for those 7 days: a small,
  bounded storage overhead.
- Spark and dbt share one role. Separating them (Spark writes bronze/silver, dbt writes gold only)
  is a one-statement change per role once there are separate deployments to separate.
- Without access logs, "who read this object?" cannot be answered. CloudTrail S3 data events are
  the switch to flip when someone needs to answer it.

## Alternatives considered
- **One bucket with an `athena-results/` prefix**: works, but versioning then also applies to
  results (noncurrent results need their own expiry rule) and IAM must carve the prefix out.
- **SSE-KMS with an AWS managed key (`aws/s3`)**: no key fee, but still KMS request charges and
  no control over the key policy: the costs of KMS without its main benefit.
- **An IAM user with access keys for the pipeline**: long-lived secrets on a laptop are the most
  common way AWS accounts leak.
- **AWS managed policies (`AmazonS3FullAccess`, `AmazonAthenaFullAccess`)**: one line each, and
  access to every bucket and workgroup in the account.
