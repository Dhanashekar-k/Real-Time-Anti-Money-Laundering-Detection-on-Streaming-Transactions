data "aws_caller_identity" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
  # Bucket names are global; the account ID makes this one unique without a random suffix.
  bucket = "stream-aml-sagemaker-${local.account_id}"
  # The Glue stage's bucket (infra/terraform/glue): read-only from here, `warehouse/` prefix only.
  glue_bucket = "stream-aml-glue-${local.account_id}"
  # Where the Glue stage's Iceberg table keeps its data and metadata files (Glue table location).
  features_prefix = "${var.glue_database}.db/${var.features_table}"
}

# One bucket for the SageMaker stage. Prefixes are conventions, not objects:
#   input/hi_medium/{train,val}/   HI-Medium training and validation Parquet, uploaded from the laptop
#                                  (the TEST split is never uploaded)
#   code/                          the job scripts (source tarballs)
#   output/train/                  model artifacts
#   output/score/                  (tx_id, score, r5_alert) Parquet of HI-Large
#   output/labels/                 the evaluation's read of the HI-Large labels (Athena UNLOAD)
resource "aws_s3_bucket" "sagemaker" {
  bucket = local.bucket

  # ttl=session: `make cloud-sagemaker-down` must leave nothing behind. Results are downloaded and
  # written to results/M12 before the teardown is proposed.
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "sagemaker" {
  bucket = aws_s3_bucket.sagemaker.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "sagemaker" {
  bucket = aws_s3_bucket.sagemaker.id

  rule {
    object_ownership = "BucketOwnerEnforced" # no ACLs
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "sagemaker" {
  bucket = aws_s3_bucket.sagemaker.id

  rule {
    bucket_key_enabled = true

    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256" # SSE-S3: free; KMS would add cost for no benefit here
    }
  }
}

# No versioning (nothing here is rewritten in place), so one rule is enough: everything expires.
resource "aws_s3_bucket_lifecycle_configuration" "sagemaker" {
  bucket = aws_s3_bucket.sagemaker.id

  rule {
    id     = "expire-everything"
    status = "Enabled"

    filter {}

    expiration {
      days = var.retention_days
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }
}

# TLS only.
data "aws_iam_policy_document" "bucket" {
  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.sagemaker.arn, "${aws_s3_bucket.sagemaker.arn}/*"]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }
}

resource "aws_s3_bucket_policy" "sagemaker" {
  bucket     = aws_s3_bucket.sagemaker.id
  policy     = data.aws_iam_policy_document.bucket.json
  depends_on = [aws_s3_bucket_public_access_block.sagemaker]
}
