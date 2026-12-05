# The role the training and processing jobs run as. Nothing broader than: its own bucket, a READ of
# the Glue stage's `warehouse/` prefix and of the one Glue database, the two SageMaker log groups,
# and the image pull from AWS's own container registry. No AmazonSageMakerFullAccess (it grants S3
# on every `sagemaker*` bucket, ECR, and more than the jobs need).

data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["sagemaker.amazonaws.com"]
    }

    # Confused-deputy guard: only SageMaker acting for this account may assume the role.
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "sagemaker_job" {
  name               = "stream-aml-sagemaker-job"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

data "aws_iam_policy_document" "sagemaker_job" {
  statement {
    sid       = "ListOwnBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.sagemaker.arn]
  }

  statement {
    sid = "ReadWriteOwnBucket"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.sagemaker.arn}/*"]
  }

  # The HI-Large warehouse: read only, one prefix. No write, no removal, no other prefix.
  statement {
    sid       = "ListGlueWarehouse"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = ["arn:aws:s3:::${local.glue_bucket}"]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["warehouse/*", "warehouse"]
    }
  }

  statement {
    sid       = "ReadGlueWarehouse"
    actions   = ["s3:GetObject"]
    resources = ["arn:aws:s3:::${local.glue_bucket}/warehouse/*"]
  }

  # The Glue Data Catalog, read only, for the one database the scoring job opens.
  statement {
    sid     = "ReadGlueCatalog"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartitions"]
    resources = [
      "arn:aws:glue:${var.region}:${local.account_id}:catalog",
      "arn:aws:glue:${var.region}:${local.account_id}:database/${var.glue_database}",
      "arn:aws:glue:${var.region}:${local.account_id}:table/${var.glue_database}/*",
    ]
  }

  statement {
    sid = "WriteJobLogs"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
      "logs:DescribeLogStreams",
    ]
    resources = [
      "${aws_cloudwatch_log_group.training.arn}:*",
      "${aws_cloudwatch_log_group.processing.arn}:*",
    ]
  }

  # Pulling the AWS-owned framework images (sagemaker-xgboost, sagemaker-scikit-learn).
  statement {
    sid       = "EcrAuthToken"
    actions   = ["ecr:GetAuthorizationToken"]
    resources = ["*"]
  }

  statement {
    sid = "EcrPullAwsImages"
    actions = [
      "ecr:BatchCheckLayerAvailability",
      "ecr:GetDownloadUrlForLayer",
      "ecr:BatchGetImage",
    ]
    resources = ["arn:aws:ecr:${var.region}:*:repository/sagemaker-*"]
  }
}

resource "aws_iam_role_policy" "sagemaker_job" {
  name   = "stream-aml-sagemaker-job"
  role   = aws_iam_role.sagemaker_job.id
  policy = data.aws_iam_policy_document.sagemaker_job.json
}
