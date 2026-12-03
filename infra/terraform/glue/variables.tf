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

variable "number_of_workers" {
  description = "Glue workers per job run (G.1X: 1 DPU = 4 vCPU, 16 GB each). D23 starts at 10; D22's fallback is 5. Capped at 12 (cost-guard, lowered from 20)."
  type        = number
  default     = 10

  validation {
    condition     = var.number_of_workers >= 2 && var.number_of_workers <= 12
    error_message = "number_of_workers must be between 2 (the Glue minimum for G.1X) and 12."
  }
}

variable "job_timeout_minutes" {
  description = "Hard stop for one job run, in minutes. 90 here; the cap is 100 (D23's earlier figure was 120)."
  type        = number
  default     = 90

  validation {
    condition     = var.job_timeout_minutes >= 1 && var.job_timeout_minutes <= 100
    error_message = "job_timeout_minutes must be between 1 and 100."
  }
}

variable "features_shuffle_partitions" {
  description = "spark.sql.shuffle.partitions for the features job (180M rows at 32 partitions meant giant tasks and an executor OOM)."
  type        = number
  default     = 512

  validation {
    condition     = var.features_shuffle_partitions >= 32 && var.features_shuffle_partitions <= 1024
    error_message = "features_shuffle_partitions must be between 32 and 1024."
  }
}

variable "athena_bytes_scanned_cutoff" {
  description = "Per-query scan limit for the Athena workgroup, in bytes (Athena bills per TB scanned). Default 10 GiB (the validation queries read two columns of Parquet)."
  type        = number
  default     = 10737418240
}

variable "config_dir" {
  description = "The four data files the jobs read (spec.yaml, fx_rates.yaml, feature_names_v1.txt, bank_a.yaml), relative to this directory; `make cloud-glue-package` writes them from git HEAD."
  type        = string
  default     = "build/config"
}

variable "manage_log_groups" {
  description = "Create /aws-glue/jobs/output and /error here (14-day retention, removed at teardown). They are account-wide and this account is shared with edgarqa, so the default is false; true only if no other Glue job has ever written to them."
  type        = bool
  default     = false
}

variable "log_retention_days" {
  description = "Retention of the Glue job log groups this root creates (/aws-glue/jobs/output and /error)."
  type        = number
  default     = 14
}

variable "code_zip_path" {
  description = "The code package the jobs import, relative to this directory (`make cloud-glue-package` builds it from git HEAD)."
  type        = string
  default     = "build/aml_code.zip"
}
