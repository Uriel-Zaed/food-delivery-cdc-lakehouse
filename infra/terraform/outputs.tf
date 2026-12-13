# Everything Spark, Trino and dbt need to point at AWS instead of MinIO + the REST catalog.
# `make tf-output` prints them after an apply.

output "aws_region" {
  description = "Region of the S3 buckets, Glue catalog and Athena workgroup."
  value       = local.region
}

output "lake_bucket" {
  description = "S3 bucket holding the Iceberg tables."
  value       = module.lake_bucket.id
}

output "warehouse_uri" {
  description = "Iceberg warehouse root: Spark's `spark.sql.catalog.lake.warehouse`."
  value       = "s3://${module.lake_bucket.id}/${local.warehouse_prefix}"
}

output "athena_results_bucket" {
  description = "S3 bucket for Athena query results (expires after a few days)."
  value       = module.athena_results_bucket.id
}

output "athena_results_uri" {
  description = "Athena result location, enforced by the workgroup: dbt-athena's `s3_staging_dir`."
  value       = "s3://${module.athena_results_bucket.id}/results/"
}

output "glue_databases" {
  description = "Glue databases per layer (Iceberg namespaces), keyed by layer."
  value       = { for k, db in aws_glue_catalog_database.layer : k => db.name }
}

output "glue_catalog_id" {
  description = "Glue Data Catalog ID (the account ID): Spark's `spark.sql.catalog.lake.glue.id` if set explicitly."
  value       = local.account_id
}

output "athena_workgroup" {
  description = "Athena workgroup with the scan cap: dbt-athena's `work_group`."
  value       = aws_athena_workgroup.lakehouse.name
}

output "athena_bytes_scanned_cutoff" {
  description = "Per-query scan cap in bytes."
  value       = var.athena_bytes_scanned_cutoff
}

output "pipeline_role_arn" {
  description = "Role that Spark and dbt assume (`role_arn` in an AWS CLI profile)."
  value       = aws_iam_role.pipeline.arn
}
