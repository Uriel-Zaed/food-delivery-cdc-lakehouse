# ---------------------------------------------------------------------------------------------
# One role for the pipeline: Spark writes Iceberg tables, dbt (through Athena) reads and writes
# them. A role, not an IAM user: it has no long-lived keys. You assume it from your own identity
# and get credentials that expire after max_session_duration.
#
# Least privilege, concretely: every statement names the exact actions and the exact resources
# (these two buckets, these three Glue databases, this one workgroup). No "s3:*", no "glue:*",
# no "Resource": "*". Each statement's Sid says what it is for.
# ---------------------------------------------------------------------------------------------

data "aws_iam_policy_document" "pipeline_trust" {
  statement {
    sid     = "AssumeFromTrustedPrincipals"
    effect  = "Allow"
    actions = ["sts:AssumeRole", "sts:TagSession"]

    principals {
      type = "AWS"
      # Default: the account itself, which means "any IAM principal in this account whose own
      # policy allows sts:AssumeRole on this role". Pass explicit ARNs to narrow it further.
      identifiers = length(var.pipeline_trusted_principal_arns) > 0 ? var.pipeline_trusted_principal_arns : ["arn:${local.partition}:iam::${local.account_id}:root"]
    }
  }
}

resource "aws_iam_role" "pipeline" {
  name                 = "${local.name_prefix}-pipeline"
  description          = "Spark (writes Iceberg) and dbt on Athena (reads/writes) for the food delivery lakehouse."
  assume_role_policy   = data.aws_iam_policy_document.pipeline_trust.json
  max_session_duration = 3600
}

locals {
  lake_arn    = module.lake_bucket.arn
  results_arn = module.athena_results_bucket.arn

  glue_catalog_arn = "arn:${local.partition}:glue:${local.region}:${local.account_id}:catalog"
  glue_database_arns = [
    for db in aws_glue_catalog_database.layer : "arn:${local.partition}:glue:${local.region}:${local.account_id}:database/${db.name}"
  ]
  glue_table_arns = [
    for db in aws_glue_catalog_database.layer : "arn:${local.partition}:glue:${local.region}:${local.account_id}:table/${db.name}/*"
  ]
}

data "aws_iam_policy_document" "pipeline" {
  # 1. Find objects, but only under warehouse/. Iceberg mostly reads paths from its metadata;
  #    listing is needed for orphan-file cleanup and by Athena's OPTIMIZE / VACUUM.
  #    GetBucketLocation lets clients find the bucket's region.
  statement {
    sid       = "LakeListWarehousePrefix"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [local.lake_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["${local.warehouse_prefix}/", "${local.warehouse_prefix}/*"]
    }
  }

  statement {
    sid       = "LakeBucketLocation"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation"]
    resources = [local.lake_arn]
  }

  # 2. Read and write table files (data, delete files, manifests, metadata.json) under
  #    warehouse/ only. DeleteObject is required: snapshot expiry and compaction remove files.
  #    The multipart actions let large Parquet writes finish or be cleaned up after a crash.
  statement {
    sid    = "LakeReadWriteTableFiles"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${local.lake_arn}/${local.warehouse_prefix}/*"]
  }

  # 3. Athena runs queries with the caller's permissions and writes results to the workgroup's
  #    output location, so the caller needs read/write there (and nothing in the lake for it).
  statement {
    sid       = "AthenaResultsBucket"
    effect    = "Allow"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [local.results_arn]
  }

  statement {
    sid    = "AthenaResultsObjects"
    effect = "Allow"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${local.results_arn}/results/*"]
  }

  # 4. Read the catalog: resolve `silver.orders` to its current Iceberg metadata file.
  #    Glue checks every ancestor of a resource, so the catalog ARN is always needed too.
  statement {
    sid    = "GlueReadLakehouseDatabases"
    effect = "Allow"
    actions = [
      "glue:GetDatabase",
      "glue:GetDatabases",
      "glue:GetTable",
      "glue:GetTables",
    ]
    resources = concat([local.glue_catalog_arn], local.glue_database_arns, local.glue_table_arns)
  }

  # 5. Create, commit to and drop tables in the three layer databases only. Every Iceberg commit
  #    is a glue:UpdateTable that swaps metadata_location, guarded by the table's VersionId
  #    (optimistic concurrency: two writers cannot both win). No CreateDatabase/DeleteDatabase:
  #    databases are Terraform's job.
  statement {
    sid    = "GlueWriteLakehouseTables"
    effect = "Allow"
    actions = [
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:DeleteTable",
      "glue:BatchDeleteTable",
    ]
    resources = concat([local.glue_catalog_arn], local.glue_database_arns, local.glue_table_arns)
  }

  # 6. Run queries, only in this workgroup, so the scan cap and result location always apply.
  statement {
    sid    = "AthenaQueryInLakehouseWorkgroup"
    effect = "Allow"
    actions = [
      "athena:GetWorkGroup",
      "athena:StartQueryExecution",
      "athena:StopQueryExecution",
      "athena:GetQueryExecution",
      "athena:BatchGetQueryExecution",
      "athena:GetQueryResults",
      "athena:GetQueryRuntimeStatistics",
      "athena:ListQueryExecutions",
    ]
    resources = [aws_athena_workgroup.lakehouse.arn]
  }

  # 7. dbt-athena looks up the default Glue-backed data catalog by name before running models.
  statement {
    sid       = "AthenaDefaultDataCatalog"
    effect    = "Allow"
    actions   = ["athena:GetDataCatalog"]
    resources = ["arn:${local.partition}:athena:${local.region}:${local.account_id}:datacatalog/AwsDataCatalog"]
  }
}

resource "aws_iam_policy" "pipeline" {
  name        = "${local.name_prefix}-pipeline"
  description = "Least-privilege access to the lakehouse buckets, Glue layer databases and Athena workgroup."
  policy      = data.aws_iam_policy_document.pipeline.json
}

resource "aws_iam_role_policy_attachment" "pipeline" {
  role       = aws_iam_role.pipeline.name
  policy_arn = aws_iam_policy.pipeline.arn
}
