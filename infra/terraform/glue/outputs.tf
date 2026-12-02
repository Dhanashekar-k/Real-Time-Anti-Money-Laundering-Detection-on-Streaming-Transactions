output "bucket" {
  description = "The bucket: landing/, warehouse/, scripts/, athena-results/."
  value       = aws_s3_bucket.glue.id
}

output "landing_uri" {
  description = "Where the raw CSVs go (copied in by hand; expires after 7 days)."
  value       = "s3://${aws_s3_bucket.glue.id}/landing/"
}

output "warehouse_uri" {
  value = local.warehouse
}

output "job_names" {
  description = "Glue job names by short name (csv_to_iceberg, features)."
  value       = { for k, j in aws_glue_job.job : k => j.name }
}

output "workgroup" {
  description = "Athena workgroup for the validation queries."
  value       = aws_athena_workgroup.validate.name
}

output "databases" {
  value = sort([for d in aws_glue_catalog_database.aml : d.name])
}

output "number_of_workers" {
  value = var.number_of_workers
}

output "job_timeout_minutes" {
  value = var.job_timeout_minutes
}

output "role_arn" {
  value = aws_iam_role.glue_job.arn
}
