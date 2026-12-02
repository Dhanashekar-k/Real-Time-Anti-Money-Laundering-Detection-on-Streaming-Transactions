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
| `aws_glue_job.job` | `aml-csv-to-iceberg`, `aml-features`: Glue `5.1`, G.1X, `number_of_workers` (default 10, max 20), timeout 90 min (max 120), 0 retries, bookmarks off |
| `aws_athena_workgroup.validate` | results to `athena-results/`, 10 GiB per-query scan cap |
| `aws_s3_object` x2 | `scripts/glue_entry.py` and `scripts/aml_code.zip` (built from git HEAD by `make cloud-glue-package`) |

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

- **The code package will not work yet.** `--extra-py-files` puts the zip on `sys.path`; the jobs read
  `features/spec.yaml`, `fx_rates.yaml`, `feature_names_v1.txt` and `connectors/banks/bank_a.yaml`
  through `Path(__file__)`, which does not resolve inside a zip. Fix before the first run (D74): unpack
  the zip at start-up. It is a change under `batch/`, so it needs the D68 review again.
- **Iceberg versions differ.** Glue 5.1 bundles Iceberg 1.10.0 (AWS docs); local Spark uses 1.12.0.
  The catalog settings are the ones in the Glue docs' example with the catalog named `lake`; a unit
  test checks that `glue.tf` and `common.catalog_confs("glue", ...)` agree.
- **`glue_version = "5.1"`** is what the AWS docs table uses; the Terraform provider's docs list `"5.0"`
  in their examples and do not mention 5.1. Terraform passes the string through, so only the first
  `apply` shows whether the API accepts it.
- **Not managed here:** the `/aws-glue/jobs/*` CloudWatch log groups Glue creates on the first run. They
  default to never expire and are probably shared with edgarqa, so `cloud-glue-down` leaves them. Give
  them a short retention once (CloudWatch Logs retention setting) rather than deleting them. The role
  cannot create databases, so `--namespace` must be `aml_hi_small` or `aml_hi_large` (the make targets
  do that); a database that already exists under those names makes the first `apply` fail with
  AlreadyExists.
- **Run limits.** `cloud-glue-run` passes the workers and timeout explicitly. HI-Small runs are capped
  at 5 workers and 30 minutes (chosen caps, not measured); HI-Large uses the job's settings (10 workers,
  90 minutes by default). The confirmation prints the resulting billing ceiling.
- **Results stay on the worker.** `--results-dir /tmp/results` is local to the Glue driver and nothing
  copies it to S3 yet, so the jobs' own `ingest.json` / `features.json` are lost; only the run record
  that `cloud-glue-run` writes (state, seconds, DPU-seconds) survives. Needs a change under `batch/`.
- **Landing expiry.** The 7-day rule on `landing/` deletes the 17 GB CSV if a session runs longer.
- **Athena** is not on CLAUDE.md's list of services known to work on the Free plan; unchecked. If it is
  refused, the fallback is to count rows with a small Glue job.
- `cloud-glue-down` refuses while a job run is active, and builds an empty placeholder zip if
  `build/` is gone (the teardown evaluates the file hash).
- **Git SHA on Glue:** the result JSON records `git_sha: unknown`, `git_dirty: null` unless
  `AML_GIT_SHA` reaches the driver; how to set a driver environment variable in a Glue job is not
  verified.
- **Cost:** Glue bills $0.44 per DPU-hour (manual/03). A run's ceiling is workers x timeout x that rate
  (10 workers, 90 min: $6.60); the real figure is computed from the run's `DPUSeconds` in
  `glue_*.json`. Athena, S3 and logs are small and not measured.
