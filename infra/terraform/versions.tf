# Pin Terraform itself and the AWS provider. The exact provider build is locked (with hashes for
# Linux and macOS, amd64 and arm64) in .terraform.lock.hcl, which is committed on purpose: everyone,
# CI included, plans with byte-identical provider code. Upgrade with `make tf-upgrade`, on purpose.
terraform {
  required_version = "~> 1.17.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
  }
}
