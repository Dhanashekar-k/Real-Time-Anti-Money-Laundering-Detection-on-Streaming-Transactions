output "bucket" {
  value = aws_s3_bucket.sagemaker.bucket
}

output "role_arn" {
  value = aws_iam_role.sagemaker_job.arn
}

output "glue_bucket" {
  value = local.glue_bucket
}
