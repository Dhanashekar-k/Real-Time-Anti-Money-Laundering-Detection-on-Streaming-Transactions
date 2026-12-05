variable "region" {
  description = "AWS region for everything in this project (D35)."
  type        = string
  default     = "us-east-2"
}

variable "aws_profile" {
  description = "Named AWS CLI profile for the stream-aml account."
  type        = string
  default     = "stream-aml"
}

variable "expected_account_id" {
  description = "12-digit ID of the stream-aml AWS account. The provider refuses any other account."
  type        = string

  validation {
    condition     = can(regex("^[0-9]{12}$", var.expected_account_id))
    error_message = "expected_account_id must be a 12-digit AWS account ID."
  }
}

variable "owner" {
  description = "Value of the `owner` tag."
  type        = string
  default     = "shekar"
}

variable "glue_database" {
  description = "The Glue Data Catalog database the scoring job reads (the HI-Large warehouse, M09)."
  type        = string
  default     = "aml_hi_large"
}

variable "retention_days" {
  description = "Days every object in the bucket and every job log is kept (D90: 7)."
  type        = number
  default     = 7

  validation {
    condition     = var.retention_days >= 1 && var.retention_days <= 14
    error_message = "retention_days must be between 1 and 14."
  }
}

variable "features_table" {
  description = "The one table of var.glue_database the scoring job may read (never raw_transactions)."
  type        = string
  default     = "features_tx"
}

variable "manage_log_groups" {
  description = "Create the two SageMaker job log groups here (7-day retention, removed with the root). The groups are account-wide: on 2026-12-05 neither existed. If one does, apply fails safe with ResourceAlreadyExists: import it or set this false."
  type        = bool
  default     = true
}
