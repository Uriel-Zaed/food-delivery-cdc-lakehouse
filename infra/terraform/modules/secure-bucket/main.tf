# A private, encrypted, TLS-only S3 bucket with cost-control lifecycle rules.
# Used twice (the lake and the Athena results), so the hardening is written once.

resource "aws_s3_bucket" "this" {
  # Checkov findings deliberately not fixed in a $5/month sandbox (see ADR 0019):
  #checkov:skip=CKV_AWS_18:Server access logs need a third bucket and cost per request; CloudTrail S3 data events can be switched on when there is a real auditor to read them.
  #checkov:skip=CKV_AWS_144:Cross-region replication doubles storage and adds transfer cost; the lake is rebuildable by replaying Kafka/bronze, and Athena results are scratch.
  #checkov:skip=CKV_AWS_145:SSE-S3 is chosen over SSE-KMS on purpose: free, no key policy, no per-request KMS charges. Switch when per-key access control or a key audit trail is required.
  #checkov:skip=CKV2_AWS_62:No consumer for S3 event notifications: Iceberg commits go through the Glue catalog, not object events.
  bucket        = var.name
  force_destroy = var.force_destroy
}

# ACLs off: the bucket owner owns every object, and access is decided by IAM and the bucket
# policy only. ACLs are the classic way buckets end up public by accident.
resource "aws_s3_bucket_ownership_controls" "this" {
  bucket = aws_s3_bucket.this.id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

# All four switches on: no public ACLs, no public bucket policy, ever.
resource "aws_s3_bucket_public_access_block" "this" {
  bucket                  = aws_s3_bucket.this.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# SSE-S3 (AES-256, keys managed by S3): free, no KMS request charges, no key policy to manage.
# SSE-KMS adds per-key and per-request costs and an audit trail per decrypt; see ADR 0019.
resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  bucket = aws_s3_bucket.this.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Only created when versioned: a bucket that never had versioning stays unversioned (once
# enabled, S3 versioning can only be suspended, never removed).
resource "aws_s3_bucket_versioning" "this" {
  count  = var.versioned ? 1 : 0
  bucket = aws_s3_bucket.this.id
  versioning_configuration {
    status = "Enabled"
  }
}

# Deny any request that is not over TLS 1.2+. Applies to every principal, admins included.
data "aws_iam_policy_document" "tls_only" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.this.arn,
      "${aws_s3_bucket.this.arn}/*",
    ]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  statement {
    sid     = "DenyOldTls"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.this.arn,
      "${aws_s3_bucket.this.arn}/*",
    ]
    principals {
      type        = "*"
      identifiers = ["*"]
    }
    condition {
      test     = "NumericLessThan"
      variable = "s3:TlsVersion"
      values   = ["1.2"]
    }
  }
}

resource "aws_s3_bucket_policy" "this" {
  bucket = aws_s3_bucket.this.id
  policy = data.aws_iam_policy_document.tls_only.json

  # The public access block must exist first, or S3 may evaluate the policy without it.
  depends_on = [aws_s3_bucket_public_access_block.this]
}

resource "aws_s3_bucket_lifecycle_configuration" "this" {
  bucket = aws_s3_bucket.this.id

  # One rule for the whole bucket (empty filter), so every action applies to every object.
  rule {
    id     = "housekeeping"
    status = "Enabled"
    filter {}

    # A multipart upload that never completes (a Spark executor killed mid-write) leaves parts
    # you pay for but cannot see in a normal listing. Clean them up after a day.
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }

    # With versioning, a delete only hides the object: the old version is still billed.
    # Iceberg's snapshot expiry and compaction delete a lot of files, so cap how long they linger.
    dynamic "noncurrent_version_expiration" {
      for_each = var.versioned ? [var.noncurrent_version_retention_days] : []
      content {
        noncurrent_days = noncurrent_version_expiration.value
      }
    }

    # Scratch buckets: delete objects N days after they were written.
    dynamic "expiration" {
      for_each = var.expire_objects_after_days == null ? [] : [var.expire_objects_after_days]
      content {
        days = expiration.value
      }
    }

    # Versioned buckets: once every old version of a key is gone, the delete marker left behind
    # is useless (and slows listings), so remove it.
    dynamic "expiration" {
      for_each = var.versioned && var.expire_objects_after_days == null ? [1] : []
      content {
        expired_object_delete_marker = true
      }
    }
  }

  # Lifecycle rules are evaluated against the current versioning state.
  depends_on = [aws_s3_bucket_versioning.this]
}
