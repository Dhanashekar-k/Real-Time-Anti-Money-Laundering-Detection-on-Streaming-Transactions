# The scale run's own bucket. Not the Glue bucket: that bucket has ONE whole-bucket lifecycle
# configuration owned by infra/terraform/glue (a second root cannot add rules to it) and is
# destroyed on its own by `make cloud-glue-down`. The cluster must be destroyable without touching
# the warehouse, and the warehouse without touching the cluster.
#
#   checkpoints/   Flink checkpoints and savepoints (expire after 3 days)
#   models/        the model artifacts the MLflow server serves to the scorer (no expiry)
#
# Prefixes are conventions, there are no folder-marker objects.
resource "aws_s3_bucket" "scale" {
  bucket = local.scale_bucket # global name; the account ID keeps it unique

  # ttl=session: `make cloud-down` must leave nothing behind. This deletes the checkpoints and the
  # model copy with the root; the model is re-copied at the start of each session (M09 B4).
  force_destroy = true
}

# Versioning is deliberately not enabled: the checkpoints are throwaway and versions would only
# keep deleted ones billed.

resource "aws_s3_bucket_public_access_block" "scale" {
  bucket = aws_s3_bucket.scale.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "scale" {
  bucket = aws_s3_bucket.scale.id

  rule {
    object_ownership = "BucketOwnerEnforced" # no ACLs
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "scale" {
  bucket = aws_s3_bucket.scale.id

  rule {
    bucket_key_enabled = true

    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256" # SSE-S3: free; KMS would add cost for no benefit here
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "scale" {
  bucket = aws_s3_bucket.scale.id

  # Flink only needs the latest checkpoints, and a session lasts hours.
  rule {
    id     = "expire-checkpoints-after-3-days"
    status = "Enabled"

    filter {
      prefix = "checkpoints/"
    }

    expiration {
      days = 3
    }

    noncurrent_version_expiration {
      noncurrent_days = 1
    }
  }

  # models/ has no rule on purpose. Bucket-wide: abort stalled multipart uploads (large checkpoint
  # files) and expire noncurrent versions (a no-op while versioning is off, kept in case it is
  # switched on).
  rule {
    id     = "abort-multipart-and-expire-noncurrent"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 2
    }

    noncurrent_version_expiration {
      noncurrent_days = 3
    }
  }
}

data "aws_iam_policy_document" "bucket" {
  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.scale.arn, "${aws_s3_bucket.scale.arn}/*"]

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

resource "aws_s3_bucket_policy" "scale" {
  bucket = aws_s3_bucket.scale.id
  policy = data.aws_iam_policy_document.bucket.json

  # Avoid racing the public-access block on the same bucket.
  depends_on = [aws_s3_bucket_public_access_block.scale]
}
