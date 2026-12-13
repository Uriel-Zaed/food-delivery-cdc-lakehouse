# tflint: catches what `terraform validate` cannot (invalid values for AWS, unused declarations,
# naming and documentation rules). Run with `make tf-lint`.
config {
  call_module_type = "local"
}

plugin "terraform" {
  enabled = true
  preset  = "all"
}

plugin "aws" {
  enabled = true
  version = "0.50.0"
  source  = "github.com/terraform-linters/tflint-ruleset-aws"
}

# The root module is split by concern (s3.tf, glue.tf, athena.tf, iam.tf, budgets.tf) instead
# of one main.tf: a reader looking for the IAM policy opens iam.tf. The child module keeps main.tf.
rule "terraform_standard_module_structure" {
  enabled = false
}
