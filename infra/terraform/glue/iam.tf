# The role the Glue jobs run as. Nothing broader than: this bucket, the two aml_ databases of the Glue
# Data Catalog, and the /aws-glue/jobs/ CloudWatch log groups. No AWSGlueServiceRole managed policy (it
# grants S3 on aws-glue-* buckets and more than the jobs need).

data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }

    # Confused-deputy guard: only Glue acting for this account may assume the role.
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "glue_job" {
  name               = "stream-aml-glue-job"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

data "aws_iam_policy_document" "glue_job" {
  statement {
    sid       = "ListBucket"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
    resources = [aws_s3_bucket.glue.arn]
  }

  statement {
    sid       = "ReadInputsAndCode"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.glue.arn}/landing/*", "${aws_s3_bucket.glue.arn}/scripts/*"]
  }

  statement {
    sid = "ReadWriteWarehouse"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.glue.arn}/warehouse/*"]
  }

  # Glue's S3 shuffle (features job): shuffle files are written, read back and cleaned up here.
  statement {
    sid = "ReadWriteShuffle"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
      "s3:AbortMultipartUpload",
      "s3:ListMultipartUploadParts",
    ]
    resources = ["${aws_s3_bucket.glue.arn}/shuffle/*"]
  }

  # The jobs write their result JSON here; they cannot read or remove it.
  statement {
    sid       = "WriteResults"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.glue.arn}/results/*"]
  }

  # Iceberg's GlueCatalog: read the two databases Terraform owns and create, read, update and drop
  # the tables in them. No CreateDatabase: a namespace the jobs made themselves would not be in
  # Terraform's state and would survive the destroy (cost-guard). `--namespace` must be aml_<ds>.
  statement {
    sid = "GlueCatalogTables"
    actions = [
      "glue:GetDatabase",
      "glue:GetTable",
      "glue:GetTables",
      "glue:CreateTable",
      "glue:UpdateTable",
      "glue:DeleteTable",
      "glue:GetTableVersion",
      "glue:GetTableVersions",
      "glue:GetPartition",
      "glue:GetPartitions",
    ]
    resources = [
      "arn:aws:glue:${var.region}:${local.account_id}:catalog",
      "arn:aws:glue:${var.region}:${local.account_id}:database/aml_hi_small",
      "arn:aws:glue:${var.region}:${local.account_id}:database/aml_hi_large",
      "arn:aws:glue:${var.region}:${local.account_id}:table/aml_hi_small/*",
      "arn:aws:glue:${var.region}:${local.account_id}:table/aml_hi_large/*",
    ]
  }

  # Listing databases is not scoped by name.
  statement {
    sid     = "GlueListDatabases"
    actions = ["glue:GetDatabases"]
    resources = [
      "arn:aws:glue:${var.region}:${local.account_id}:catalog",
      "arn:aws:glue:${var.region}:${local.account_id}:database/*",
    ]
  }

  statement {
    sid = "Logs"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:PutLogEvents",
      "logs:DescribeLogStreams",
    ]
    resources = [
      "arn:aws:logs:${var.region}:${local.account_id}:log-group:/aws-glue/jobs/*",
      "arn:aws:logs:${var.region}:${local.account_id}:log-group:/aws-glue/jobs/*:log-stream:*",
    ]
  }
}

resource "aws_iam_role_policy" "glue_job" {
  name   = "stream-aml-glue-job"
  role   = aws_iam_role.glue_job.id
  policy = data.aws_iam_policy_document.glue_job.json
}
