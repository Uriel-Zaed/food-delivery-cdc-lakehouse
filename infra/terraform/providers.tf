provider "aws" {
  region = var.aws_region

  # Every resource that supports tags gets these, so Cost Explorer can split the bill by
  # project / env / cost-center without anyone remembering to tag by hand.
  default_tags {
    tags = local.tags
  }
}

# Who and where we are, resolved at plan time. Used to make bucket names globally unique and to
# build exact ARNs for IAM (no account-wide wildcards).
data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}
data "aws_region" "current" {}
