variable "name" {
  description = "Globally unique bucket name."
  type        = string

  validation {
    condition     = can(regex("^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", var.name))
    error_message = "Bucket names are 3-63 characters: lowercase letters, digits, dots and hyphens."
  }
}

variable "versioned" {
  description = "Keep previous versions of overwritten or deleted objects."
  type        = bool
}

variable "noncurrent_version_retention_days" {
  description = "Days before a noncurrent version is deleted. Only used when versioned = true."
  type        = number
  default     = 7
}

variable "expire_objects_after_days" {
  description = "Delete every object this many days after it was written (null = never). For scratch data such as query results."
  type        = number
  default     = null

  validation {
    condition     = var.expire_objects_after_days == null ? true : var.expire_objects_after_days >= 1
    error_message = "expire_objects_after_days must be null or at least 1."
  }
}

variable "force_destroy" {
  description = "Allow `terraform destroy` to delete the bucket while it still holds objects."
  type        = bool
  default     = false
}
