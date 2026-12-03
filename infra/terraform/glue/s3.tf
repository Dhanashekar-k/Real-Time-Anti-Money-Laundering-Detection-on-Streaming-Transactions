data "aws_caller_identity" "current" {}

locals {
  account_id = data.aws_caller_identity.current.account_id
  # Bucket names are global; the account ID makes this one unique without a random suffix.
  bucket = "stream-aml-glue-${local.account_id}"
}

# One bucket for the whole Glue stage. Prefixes are conventions, not objects (no 0-byte "folder"
# markers: Hadoop-style listings trip over them):
#   landing/         raw CSVs copied in by hand (expires after 7 days)
#   warehouse/       the Iceberg warehouse the jobs write (catalog `lake`)
#   scripts/         glue_entry.py, the code zip and scripts/config/ (data files), uploaded by this root
#   shuffle/         Glue S3 shuffle files of the features job (expire after 2 days)
#   results/         the jobs' result JSON (ingest.json, features.json), written by the jobs
#   athena-results/  Athena query output
resource "aws_s3_bucket" "glue" {
  bucket = local.bucket

  # ttl=session: `make cloud-glue-down` must leave nothing behind, and a versioned bucket cannot be
  # removed while old versions exist. This DELETES the warehouse with the root; re-running the jobs
  # rebuilds it.
  force_destroy = true
}

resource "aws_s3_bucket_versioning" "glue" {
  bucket = aws_s3_bucket.glue.id

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "glue" {
  bucket = aws_s3_bucket.glue.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "glue" {
  bucket = aws_s3_bucket.glue.id

  rule {
    object_ownership = "BucketOwnerEnforced" # no ACLs
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "glue" {
  bucket = aws_s3_bucket.glue.id

  rule {
    bucket_key_enabled = true

    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256" # SSE-S3: free; KMS would add cost for no benefit here
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "glue" {
  bucket = aws_s3_bucket.glue.id

  # The raw CSVs are 17 GB; they are copied in, used once, then not needed (M09 step 6).
  rule {
    id     = "expire-landing-after-7-days"
    status = "Enabled"

    filter {
      prefix = "landing/"
    }

    expiration {
      days = 7
    }

    noncurrent_version_expiration {
      noncurrent_days = 1
    }
  }

  # Versioning keeps every deleted or replaced object. Iceberg rewrites and removes files all the
  # time, so without this the old versions would be billed until the root is destroyed.
  rule {
    id     = "expire-noncurrent-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 3
    }

    expiration {
      expired_object_delete_marker = true
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 2
    }
  }

  # Glue does not delete S3 shuffle files after a job (Glue docs); the docs advise a short lifecycle
  # on the prefix. On a versioned bucket the 2 days only add a delete marker; the noncurrent rule
  # then removes the data about a day later (roughly 3 days in all).
  rule {
    id     = "expire-shuffle-after-2-days"
    status = "Enabled"

    filter {
      prefix = "shuffle/"
    }

    expiration {
      days = 2
    }

    noncurrent_version_expiration {
      noncurrent_days = 1
    }
  }

  # Query results are throwaway.
  rule {
    id     = "expire-athena-results"
    status = "Enabled"

    filter {
      prefix = "athena-results/"
    }

    expiration {
      days = 7
    }
  }

  # Versioning must be on before a noncurrent-version rule is applied.
  depends_on = [aws_s3_bucket_versioning.glue]
}

data "aws_iam_policy_document" "bucket" {
  statement {
    sid       = "DenyInsecureTransport"
    effect    = "Deny"
    actions   = ["s3:*"]
    resources = [aws_s3_bucket.glue.arn, "${aws_s3_bucket.glue.arn}/*"]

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

resource "aws_s3_bucket_policy" "glue" {
  bucket = aws_s3_bucket.glue.id
  policy = data.aws_iam_policy_document.bucket.json

  # Avoid racing the public-access block on the same bucket.
  depends_on = [aws_s3_bucket_public_access_block.glue]
}

# The job script and the code it imports. The zip is built from git HEAD by `make cloud-glue-package`
# (a missing file makes the plan fail, on purpose: the jobs would have nothing to run).
resource "aws_s3_object" "glue_entry" {
  bucket = aws_s3_bucket.glue.id
  key    = "scripts/glue_entry.py"
  source = "${path.module}/../../../batch/spark/glue_entry.py"
  etag   = filemd5("${path.module}/../../../batch/spark/glue_entry.py")
}

# The data files the jobs read, one object each: Glue copies them to the driver's working directory
# (`--extra-files`). Same bytes as inside the zip (both come from git HEAD).
locals {
  config_files = toset(["spec.yaml", "fx_rates.yaml", "feature_names_v1.txt", "bank_a.yaml"])
}

resource "aws_s3_object" "config" {
  for_each = local.config_files

  bucket = aws_s3_bucket.glue.id
  key    = "scripts/config/${each.key}"
  source = "${path.module}/${var.config_dir}/${each.key}"
  etag   = filemd5("${path.module}/${var.config_dir}/${each.key}")
}

resource "aws_s3_object" "code" {
  bucket = aws_s3_bucket.glue.id
  key    = "scripts/aml_code.zip"
  source = "${path.module}/${var.code_zip_path}"
  etag   = filemd5("${path.module}/${var.code_zip_path}")
}
