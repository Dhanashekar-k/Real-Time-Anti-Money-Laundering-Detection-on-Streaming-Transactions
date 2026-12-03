# Glue Data Catalog databases = Iceberg namespaces of the catalog `lake` (aml_<ds>). No crawlers:
# the Iceberg jobs register their own tables in the catalog.
resource "aws_glue_catalog_database" "aml" {
  for_each = toset(["aml_hi_small", "aml_hi_large"])

  name        = each.key
  description = "Iceberg namespace ${each.key} (catalog lake); tables are written by the aml-* jobs"
}

locals {
  warehouse = "s3://${aws_s3_bucket.glue.id}/warehouse"

  # Iceberg catalog for Glue 5.1, the same keys common.catalog_confs("glue", warehouse) gives (a unit
  # test checks that they agree). Glue takes several Spark settings in ONE `--conf` value: the first
  # has no prefix, each later one is prefixed with "--conf " (Glue docs, "Using the Iceberg framework
  # in AWS Glue"). The docs example names the catalog glue_catalog; here it is `lake`, the name every
  # job and test already uses.
  spark_confs = [
    "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog",
    "spark.sql.catalog.lake.warehouse=${local.warehouse}",
    "spark.sql.catalog.lake.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
  ]

  # Extra settings for the features job only (the HI-Large write died at 32 shuffle partitions:
  # giant tasks, an executor OOM, its shuffle output lost). The ingest job is left as it ran.
  #  * 512 shuffle partitions instead of the code's former 32 (batch/spark/common.py now keeps the
  #    value the job's --conf gives on Glue).
  #  * Glue's S3 shuffle (Glue docs, "Storing Spark shuffle data"): shuffle files go to this prefix,
  #    so they outlive an executor. `--write-shuffle-files-to-s3` is a flag whose value is ignored.
  features_confs = [
    "spark.sql.shuffle.partitions=${var.features_shuffle_partitions}",
    "spark.shuffle.glue.s3ShuffleBucket=s3://${aws_s3_bucket.glue.id}/shuffle",
  ]

  jobs = {
    "csv_to_iceberg" = "aml-csv-to-iceberg"
    "features"       = "aml-features"
  }
}

resource "aws_glue_job" "job" {
  for_each = local.jobs

  name     = each.value
  role_arn = aws_iam_role.glue_job.arn

  # Glue 5.1 = Spark 3.5.6, Python 3.11 (D23), the same minor line as local Spark 3.5. The provider
  # documents "5.0" in its examples and does not list 5.1; the value is passed to the API as is, so
  # only a real run (or `aws glue create-job`) can confirm that "5.1" is accepted.
  glue_version      = "5.1"
  worker_type       = "G.1X"
  number_of_workers = var.number_of_workers
  execution_class   = "STANDARD"

  # Minutes. Hard stop for a stuck run; 0 retries so a failing run is not paid for twice (rule 5).
  timeout     = var.job_timeout_minutes
  max_retries = 0

  command {
    name            = "glueetl"
    python_version  = "3"
    script_location = "s3://${aws_s3_bucket.glue.id}/${aws_s3_object.glue_entry.key}"
  }

  execution_property {
    max_concurrent_runs = 1
  }

  # Per-run arguments (--ds, --trans, --namespace) are passed by `make cloud-glue-run`.
  default_arguments = merge(
    {
      "--job"                       = each.key # read by glue_entry.py
      "--warehouse"                 = local.warehouse
      "--results-dir"               = "s3://${aws_s3_bucket.glue.id}/results" # result JSON survives the worker
      "--datalake-formats"          = "iceberg"                               # Glue's own Iceberg jars (1.10.0 on 5.1; local is 1.12.0)
      "--conf"                      = join(" --conf ", concat(local.spark_confs, each.key == "features" ? local.features_confs : []))
      "--job-bookmark-option"       = "job-bookmark-disable"
      "--additional-python-modules" = "pyyaml==6.0.4" # the version `uv` resolves locally
      "--extra-py-files"            = "s3://${aws_s3_bucket.glue.id}/${aws_s3_object.code.key}"
      # Glue copies these to the DRIVER's working directory before the script runs (Glue docs,
      # "--extra-files"); features/config_path.py reads them there. Workers use the copy in the zip.
      "--extra-files" = join(",", [for k in sort(keys(aws_s3_object.config)) : "s3://${aws_s3_bucket.glue.id}/${aws_s3_object.config[k].key}"])
    },
    each.key == "features" ? { "--write-shuffle-files-to-s3" = "true" } : {},
  )

  depends_on = [aws_iam_role_policy.glue_job, aws_cloudwatch_log_group.glue]
}
