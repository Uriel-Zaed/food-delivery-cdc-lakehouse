# Two buckets, not one bucket with two prefixes:
# - the lake is versioned (undo window for accidental deletes) and kept;
# - Athena results are scratch: unversioned, deleted after a few days, and a role can be given
#   results access without any access to the lake.
# Different lifecycle and access rules per bucket are simpler than per-prefix exceptions.

module "lake_bucket" {
  source = "./modules/secure-bucket"

  name                              = local.lake_bucket_name
  versioned                         = true
  noncurrent_version_retention_days = var.noncurrent_version_retention_days
  force_destroy                     = var.force_destroy_buckets
}

module "athena_results_bucket" {
  source = "./modules/secure-bucket"

  name                      = local.results_bucket_name
  versioned                 = false
  expire_objects_after_days = var.athena_results_retention_days
  force_destroy             = var.force_destroy_buckets
}
