# infra/terraform/glue

The Glue stage of M09 (5b): one S3 bucket, a minimal IAM role, two Glue Data Catalog databases
(`aml_hi_small`, `aml_hi_large`), two Glue 5.1 jobs that run the same `batch/spark` code as the
local pipeline, and an Athena workgroup for the validation counts.
**Written and validated (`fmt`, `validate`, static tests). Not planned, not applied, no job has run.**

| Resource | Notes |
|---|---|
| `aws_s3_bucket.glue` `stream-aml-glue-<account>` | versioned, public access blocked, SSE-S3, TLS only. Prefixes `landing/` (expires in 7 days), `warehouse/`, `scripts/`, `athena-results/` are conventions, there are no folder-marker objects. `force_destroy = true`: `cloud-glue-down` deletes the warehouse too |
| `aws_iam_role.glue_job` | S3 on this bucket only (read `landing/` and `scripts/`, read-write `warehouse/`), the two databases' tables in the Glue Data Catalog (no CreateDatabase), CloudWatch Logs on `/aws-glue/jobs/*`. No managed policy |
| `aws_glue_catalog_database.aml` | `aml_hi_small`, `aml_hi_large` (Iceberg namespaces of the catalog `lake`). No crawlers |
| `aws_glue_job.job` | `aml-csv-to-iceberg`, `aml-features`: Glue `5.1`, G.1X, `number_of_workers` (default 10, max 12), timeout 90 min (max 100), 0 retries, bookmarks off |
| `aws_athena_workgroup.validate` | results to `athena-results/`, 10 GiB per-query scan cap |
| `aws_s3_object` x6 | `scripts/glue_entry.py`, `scripts/aml_code.zip` and the four data files under `scripts/config/` (all from git HEAD, built by `make cloud-glue-package`) |
| `aws_cloudwatch_log_group.glue` x0 (x2 if `manage_log_groups = true`) | `/aws-glue/jobs/output` and `/error`, 14-day retention. Account-wide groups: see "Log groups" below |

## Run it (you, in your own terminal)

1. `aws login` (or whatever refreshes the `stream-aml` profile); `make cloud-bootstrap` must have been applied once.
2. `cp infra/terraform/glue/terraform.tfvars.example infra/terraform/glue/terraform.tfvars` and fill in the account ID (gitignored).
3. `make cloud-glue-up` builds the code zip from HEAD, runs `terraform init` with the state bucket from
   the bootstrap root (or `TF_STATE_BUCKET=`), shows the plan and waits for you to type `yes`.
4. Copy the CSVs to `s3://stream-aml-glue-<account>/landing/<ds>/` (`terraform output landing_uri`).
5. `make cloud-glue-run JOB=csv_to_iceberg DS=hi_small`, then `JOB=features`, then
   `make cloud-glue-validate DS=hi_small`. Each prints what it will do and the billing ceiling, and
   waits for `yes`. Results: `results/M09/<ds>/glue_*.json`.
6. `make cloud-glue-down` when done (shows the teardown plan, waits for `yes`).

No target uses the auto-approve flag; `up`, `down`, `run` and `validate` refuse without a terminal.

## Things to know

- **Data files.** The jobs read `spec.yaml`, `fx_rates.yaml`, `feature_names_v1.txt` and `bank_a.yaml`.
  They are uploaded to `scripts/config/` and passed as `--extra-files`; the Glue docs say Glue copies
  them to the working directory **of the driver** before the script runs (executors: not stated).
  `features/config_path.py` looks, in order, at `$AML_CONFIG_DIR`, the checkout, the working
  directory, and the copy inside `aml_code.zip` (that is what a Python worker uses). Unit tests cover
  each case; none of it has run on Glue.
- **Iceberg versions differ.** Glue 5.1 bundles Iceberg 1.10.0 (AWS docs); local Spark uses 1.12.0.
  The catalog settings are the ones in the Glue docs' example with the catalog named `lake`; a unit
  test checks that `glue.tf` and `common.catalog_confs("glue", ...)` agree.
- **`glue_version = "5.1"`** is what the AWS docs table uses; the Terraform provider's docs list `"5.0"`
  in their examples and do not mention 5.1. Terraform passes the string through, so only the first
  `apply` shows whether the API accepts it.
- **Log groups: off by default.** `manage_log_groups = false`: the root does not touch the account-wide
  `/aws-glue/jobs/output` and `/error` groups (this account is shared with edgarqa), so Glue creates them
  on the first run with no expiry and `cloud-glue-down` leaves them. Set it to `true` only if no other
  Glue job has used them: then `logs.tf` creates them with 14-day retention and the teardown removes
  them, and an existing group makes the apply fail with ResourceAlreadyExistsException.
- **Databases.** The role cannot create databases, so `--namespace` must be `aml_hi_small` or
  `aml_hi_large` (the make targets do that); a database that already exists under those names makes
  the first `apply` fail with AlreadyExists.
- **Run limits.** `cloud-glue-run` passes the workers and timeout explicitly. HI-Small runs are capped
  at 5 workers and 30 minutes (chosen caps, not measured); HI-Large uses the job's settings (10 workers,
  90 minutes by default). The confirmation prints the resulting billing ceiling.
- **Results.** `--results-dir` is `s3://<bucket>/results`: each job uploads `ingest.json` /
  `features.json` to `results/<ds>/` (the role can write there, not read). They are deleted with the
  bucket: `aws s3 cp` them before `make cloud-glue-down`. `cloud-glue-run` does not copy them yet.
- **Landing expiry.** The 7-day rule on `landing/` deletes the 17 GB CSV if a session runs longer.
- **Athena** is not on CLAUDE.md's list of services known to work on the Free plan; unchecked. If it is
  refused, the fallback is to count rows with a small Glue job.
- `cloud-glue-down` refuses while a job run is active, and builds an empty placeholder zip if
  `build/` is gone (the teardown evaluates the file hash).
- **Git SHA on Glue:** the job's result JSON used to say `git_sha: unknown` (nothing set
  `AML_GIT_SHA`). `glue_entry.py` now reads the commit from the code zip's comment (`git archive`
  writes it) and sets it before the job starts; `git_dirty` stays null. Not yet seen on a Glue run
  (D80). `cloud-glue-run` also refuses to start unless the zip, `glue_entry.py` and the config files
  in S3 are what HEAD builds, and records the deployed zip's md5 and commit.
- **Cost:** Glue bills $0.44 per DPU-hour (manual/03). A run's ceiling is workers x timeout x that rate
  (10 workers, 90 min: $6.60); the real figure is computed from the run's `DPUSeconds` in
  `glue_*.json`. Athena, S3 and logs are small and not measured.
