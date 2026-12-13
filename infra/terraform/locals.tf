locals {
  name_prefix = "${var.project}-${var.env}"
  account_id  = data.aws_caller_identity.current.account_id
  partition   = data.aws_partition.current.partition
  region      = data.aws_region.current.region

  tags = {
    project       = var.project
    env           = var.env
    owner         = var.owner
    "cost-center" = var.cost_center
    managed-by    = "terraform"
    repo          = "food-delivery-cdc-lakehouse"
  }

  # Bucket names are global across all AWS accounts, so the account ID makes them unique.
  lake_bucket_name    = "${local.name_prefix}-lake-${local.account_id}"
  results_bucket_name = "${local.name_prefix}-athena-results-${local.account_id}"

  # Iceberg tables live under warehouse/<layer>/..., the same layout the local REST catalog
  # uses on MinIO, so moving to AWS changes the bucket name and nothing else.
  warehouse_prefix = "warehouse"
  layers           = toset(["bronze", "silver", "gold"])
}
