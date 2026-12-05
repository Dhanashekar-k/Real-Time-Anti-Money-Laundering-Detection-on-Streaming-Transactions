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

  # Reads: the inputs, the job code and the trained model. Writes: only the two output prefixes.
  # Not output/labels/ (the evaluation's label read lands there; the jobs never need it).
  statement {
    sid     = "ReadOwnBucketInputs"
    actions = ["s3:GetObject"]
    resources = [
      "${aws_s3_bucket.sagemaker.arn}/input/*",
      "${aws_s3_bucket.sagemaker.arn}/code/*",
      "${aws_s3_bucket.sagemaker.arn}/output/model/*",
    ]
  }

  statement {
    sid = "WriteOwnBucketOutputs"
    actions = [
      "s3:PutObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = [
      "${aws_s3_bucket.sagemaker.arn}/output/train/*",
      "${aws_s3_bucket.sagemaker.arn}/output/score/*",
    ]
  }

  # The HI-Large FEATURES table only: read only, one table's prefix (its data and metadata files).
  # Not raw_transactions, which holds the label and the split. No write, no removal.
  statement {
    sid       = "ListGlueWarehouse"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = ["arn:aws:s3:::${local.glue_bucket}"]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["warehouse/${local.features_prefix}/*", "warehouse/${local.features_prefix}"]
    }
  }

  statement {
    sid       = "ReadGlueWarehouse"
    actions   = ["s3:GetObject"]
    resources = ["arn:aws:s3:::${local.glue_bucket}/warehouse/${local.features_prefix}/*"]
  }

  # The Glue Data Catalog, read only: the one table the scoring job opens.
  statement {
    sid     = "ReadGlueCatalog"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetPartitions"]
    resources = [
      "arn:aws:glue:${var.region}:${local.account_id}:catalog",
      "arn:aws:glue:${var.region}:${local.account_id}:database/${var.glue_database}",
      "arn:aws:glue:${var.region}:${local.account_id}:table/${var.glue_database}/${var.features_table}",
    ]
  }

  # D94: SageMaker calls CreateLogGroup before writing a stream even when Terraform created the group;
  # without it every job's log writes were denied. The group ARN without and with `:*`: IAM matches
  # CreateLogGroup against the plain name, and the stream actions below against `:*`.
  statement {
    sid     = "CreateJobLogGroups"
    actions = ["logs:CreateLogGroup"]
    resources = [
      "arn:aws:logs:${var.region}:${local.account_id}:log-group:/aws/sagemaker/TrainingJobs",
      "arn:aws:logs:${var.region}:${local.account_id}:log-group:/aws/sagemaker/TrainingJobs:*",
      "arn:aws:logs:${var.region}:${local.account_id}:log-group:/aws/sagemaker/ProcessingJobs",
      "arn:aws:logs:${var.region}:${local.account_id}:log-group:/aws/sagemaker/ProcessingJobs:*",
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
      "arn:aws:logs:${var.region}:${local.account_id}:log-group:/aws/sagemaker/TrainingJobs:*",
      "arn:aws:logs:${var.region}:${local.account_id}:log-group:/aws/sagemaker/ProcessingJobs:*",
    ]
  }

  # Job metrics (CPU, memory) in the namespaces SageMaker uses.
  statement {
    sid       = "PutJobMetrics"
    actions   = ["cloudwatch:PutMetricData"]
    resources = ["*"]

    condition {
      test     = "StringLike"
      variable = "cloudwatch:namespace"
      values   = ["/aws/sagemaker/*"]
    }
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
