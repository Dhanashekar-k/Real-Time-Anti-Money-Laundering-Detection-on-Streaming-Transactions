# Athena reads the Iceberg tables the jobs wrote (row and laundering counts, M09 step 5).
resource "aws_athena_workgroup" "validate" {
  name = "stream-aml"

  # ttl=session: destroy must not be blocked by saved queries.
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false
    # Athena bills per TB scanned; a query that would scan more than this is cancelled.
    bytes_scanned_cutoff_per_query = var.athena_bytes_scanned_cutoff

    result_configuration {
      output_location = "s3://${aws_s3_bucket.glue.id}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}
