resource "aws_athena_workgroup" "lakehouse" {
  name        = local.name_prefix
  description = "Queries and dbt runs for the food delivery lakehouse. Scan-capped per query."
  state       = "ENABLED"

  # Deletes saved queries and query history with the workgroup, so `terraform destroy` finishes.
  force_destroy = true

  configuration {
    # Clients cannot override the settings below (output location, encryption, the scan cap).
    # Without this, any client can send its own result location and skip the guard rails.
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true

    # The "$5,000 query" guard: Athena cancels a query as soon as it has scanned this much.
    # You pay for what was scanned before the cancel, never more.
    bytes_scanned_cutoff_per_query = var.athena_bytes_scanned_cutoff

    engine_version {
      # Engine v3 is Trino-based: the same SQL dialect as the local Trino, and Iceberg MERGE,
      # time travel and OPTIMIZE support.
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location       = "s3://${module.athena_results_bucket.id}/results/"
      expected_bucket_owner = local.account_id

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
