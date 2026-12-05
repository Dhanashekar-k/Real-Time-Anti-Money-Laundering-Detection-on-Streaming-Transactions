# SageMaker writes its job logs to these two groups and creates them with no retention if they do not
# exist. Declaring them here gives them the retention and the tags, and the teardown removes them
# (a group that already existed would need `terraform import` first; none did when this was written).
resource "aws_cloudwatch_log_group" "training" {
  name              = "/aws/sagemaker/TrainingJobs"
  retention_in_days = var.retention_days
}

resource "aws_cloudwatch_log_group" "processing" {
  name              = "/aws/sagemaker/ProcessingJobs"
  retention_in_days = var.retention_days
}
