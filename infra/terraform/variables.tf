variable "aws_region" {
  description = "Region for every regional resource (S3, Glue, Athena, IAM is global)."
  type        = string
  default     = "eu-west-1"

  validation {
    condition     = can(regex("^[a-z]{2}(-gov)?-[a-z]+-[0-9]$", var.aws_region))
    error_message = "aws_region must look like eu-west-1 or us-east-1."
  }
}

variable "project" {
  description = "Short project name, used as the first part of every resource name."
  type        = string
  default     = "fd-lakehouse"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,19}$", var.project))
    error_message = "project must be 2-20 characters: lowercase letters, digits and hyphens, starting with a letter (it ends up in S3 bucket names)."
  }
}

variable "env" {
  description = "Environment name. Only dev exists today; the variable keeps names and tags honest if prod ever does."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.env)
    error_message = "env must be one of dev, staging, prod."
  }
}

variable "owner" {
  description = "Team or person responsible for these resources (the `owner` tag). Not an email address."
  type        = string
  default     = "data-platform"

  validation {
    condition     = length(var.owner) > 0 && length(var.owner) <= 64 && !strcontains(var.owner, "@")
    error_message = "owner must be 1-64 characters and must not be an email address (tags are visible to anyone who can list resources)."
  }
}

variable "cost_center" {
  description = "Value of the `cost-center` tag, for splitting the bill in Cost Explorer."
  type        = string
  default     = "portfolio"

  validation {
    condition     = can(regex("^[A-Za-z0-9_.:/=+@-]{1,64}$", var.cost_center))
    error_message = "cost_center must be 1-64 characters valid in an AWS tag value."
  }
}

variable "budget_alert_email" {
  description = "Where AWS Budgets sends cost alerts. Required, no default: set it in terraform.tfvars (gitignored) or TF_VAR_budget_alert_email."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.budget_alert_email))
    error_message = "budget_alert_email must be an email address."
  }
}

variable "monthly_budget_usd" {
  description = "Monthly cost budget in USD. Alerts fire at 50%, 80%, 100% actual and 100% forecast."
  type        = number
  default     = 5

  validation {
    condition     = var.monthly_budget_usd > 0 && var.monthly_budget_usd <= 100
    error_message = "monthly_budget_usd must be between 0 and 100: this is a sandbox."
  }
}

variable "athena_bytes_scanned_cutoff" {
  description = "Athena cancels any query in the workgroup that scans more than this many bytes. Default 1 GiB = about $0.005 at $5/TB."
  type        = number
  default     = 1073741824

  validation {
    # 10 MB is the smallest value Athena accepts.
    condition     = var.athena_bytes_scanned_cutoff >= 10485760 && var.athena_bytes_scanned_cutoff == floor(var.athena_bytes_scanned_cutoff)
    error_message = "athena_bytes_scanned_cutoff must be a whole number of bytes, at least 10485760 (10 MB, Athena's minimum)."
  }
}

variable "athena_results_retention_days" {
  description = "Days to keep Athena query results before the lifecycle rule deletes them."
  type        = number
  default     = 7

  validation {
    condition     = var.athena_results_retention_days >= 1 && var.athena_results_retention_days <= 90
    error_message = "athena_results_retention_days must be between 1 and 90."
  }
}

variable "noncurrent_version_retention_days" {
  description = "Days to keep overwritten or deleted object versions in the lake bucket (the undo window)."
  type        = number
  default     = 7

  validation {
    condition     = var.noncurrent_version_retention_days >= 1 && var.noncurrent_version_retention_days <= 365
    error_message = "noncurrent_version_retention_days must be between 1 and 365."
  }
}

variable "pipeline_trusted_principal_arns" {
  description = "IAM users or roles allowed to assume the pipeline role. Empty = any principal in this account that is itself allowed sts:AssumeRole on it."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for arn in var.pipeline_trusted_principal_arns : can(regex("^arn:aws[a-z-]*:iam::[0-9]{12}:(user|role)/.+$", arn))])
    error_message = "Each entry must be an IAM user or role ARN, e.g. arn:aws:iam::123456789012:user/alice."
  }
}

variable "force_destroy_buckets" {
  description = "Let `terraform destroy` delete buckets that still contain objects. True for a sandbox you want to tear down to $0; set false for anything you care about."
  type        = bool
  default     = true
}
