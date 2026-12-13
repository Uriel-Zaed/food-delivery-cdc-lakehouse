# ---------------------------------------------------------------------------------------------
# State backend
#
# Default: LOCAL state (terraform.tfstate in this folder, gitignored). Right for one person
# running a short-lived sandbox: nothing to bootstrap, and `terraform destroy` leaves no trace.
#
# For a team, use the S3 backend below. Since Terraform 1.10 the S3 backend locks state with a
# lock file in the same bucket (`use_lockfile = true`); a DynamoDB table is no longer needed.
#
# One-time bootstrap (the state bucket cannot be managed by the state it stores):
#   1. Create a bucket by hand or with a tiny separate root module, e.g.
#      fd-lakehouse-tfstate-<account-id>, with versioning ON (to recover a corrupted state),
#      SSE ON and all public access blocked.
#   2. Uncomment the block below and fill in the bucket and region.
#   3. Run `terraform init -migrate-state`: Terraform copies the local state into S3.
#   4. Delete the local terraform.tfstate* files once `terraform plan` shows no changes.
# Backend blocks cannot use variables: values are literals or come from `-backend-config=...`.
# ---------------------------------------------------------------------------------------------

# terraform {
#   backend "s3" {
#     bucket       = "fd-lakehouse-tfstate-123456789012"
#     key          = "lakehouse/dev/terraform.tfstate"
#     region       = "eu-west-1"
#     encrypt      = true
#     use_lockfile = true # native S3 locking: writes <key>.tflock next to the state
#   }
# }
