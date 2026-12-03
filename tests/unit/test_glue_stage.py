"""The Glue stage (M09 5b): infra/terraform/glue and ops/cloud_glue.py, checked as text and as pure
functions. Nothing here calls AWS or Terraform, and nothing here shows the jobs run on Glue 5.1."""

import io
import re
from decimal import Decimal
from pathlib import Path

import pytest

from batch.spark import common
from ops import cloud_glue

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
GLUE = ROOT / "infra" / "terraform" / "glue"


def _tf() -> str:
    return "\n".join(p.read_text() for p in sorted(GLUE.glob("*.tf")))


# --- Terraform root ------------------------------------------------------------------------------


def test_job_definition_follows_the_agreed_settings() -> None:
    text = _tf()
    assert 'glue_version      = "5.1"' in text
    assert 'worker_type       = "G.1X"' in text
    assert re.search(r"^\s*max_retries\s*=\s*0\s*$", text, re.MULTILINE)
    assert re.search(r"^\s*timeout\s*=\s*var\.job_timeout_minutes\s*$", text, re.MULTILINE)
    assert "job-bookmark-disable" in text
    assert "job-bookmark-enable" not in text


def test_variable_defaults_and_caps() -> None:
    text = (GLUE / "variables.tf").read_text()
    workers = re.search(r'variable "number_of_workers" \{.*?default\s*=\s*(\d+)', text, re.S)
    timeout = re.search(r'variable "job_timeout_minutes" \{.*?default\s*=\s*(\d+)', text, re.S)
    assert workers and int(workers.group(1)) == 10
    assert timeout and int(timeout.group(1)) == 90
    assert "var.number_of_workers <= 12" in text
    assert "var.job_timeout_minutes <= 100" in text


@pytest.mark.parametrize(
    "banned",
    [
        "aws_glue_crawler",
        "aws_glue_dev_endpoint",
        "aws_glue_ml_transform",
        "aws_emr",
        "aws_msk",
        "aws_nat_gateway",
    ],
)
def test_nothing_that_is_not_needed_or_not_available(banned: str) -> None:
    assert banned not in _tf()


def test_provider_tags_and_account_guard() -> None:
    text = (GLUE / "providers.tf").read_text()
    assert 'project = "stream-aml"' in text
    assert 'ttl     = "session"' in text
    assert "allowed_account_ids" in text
    assert "region  = var.region" in text


def test_backend_is_s3_with_lockfile_and_no_bucket_committed() -> None:
    text = (GLUE / "versions.tf").read_text()
    assert re.search(r'backend "s3"', text)
    assert re.search(r"use_lockfile\s*=\s*true", text)
    assert not re.search(
        r"^\s*bucket\s*=", text, re.MULTILINE
    )  # passed at init, it holds the account ID


def test_bucket_is_versioned_private_and_landing_expires_in_seven_days() -> None:
    text = (GLUE / "s3.tf").read_text()
    assert 'status = "Enabled"' in text and "aws_s3_bucket_versioning" in text
    for flag in (
        "block_public_acls",
        "block_public_policy",
        "ignore_public_acls",
        "restrict_public_buckets",
    ):
        assert re.search(rf"{flag}\s*=\s*true", text)
    landing = re.search(r'prefix = "landing/"\s*\}\s*expiration \{\s*days = (\d+)', text)
    assert landing and landing.group(1) == "7"


def test_role_is_not_the_broad_managed_policy_and_is_scoped_to_the_bucket() -> None:
    text = (GLUE / "iam.tf").read_text()
    code = "\n".join(ln for ln in text.splitlines() if not ln.lstrip().startswith("#"))
    assert "AWSGlueServiceRole" not in code
    assert '"*"' not in code.replace('"s3:*"', "")  # no wildcard action or resource
    assert "aws_s3_bucket.glue.arn" in code
    assert "aws:SourceAccount" in code


def test_athena_results_go_to_the_athena_results_prefix() -> None:
    assert (
        'output_location = "s3://${aws_s3_bucket.glue.id}/athena-results/"'
        in (GLUE / "athena.tf").read_text()
    )


def test_both_databases_and_both_jobs_are_defined() -> None:
    text = _tf()
    assert '["aml_hi_small", "aml_hi_large"]' in text
    assert '"aml-csv-to-iceberg"' in text and '"aml-features"' in text


def test_job_conf_is_what_common_catalog_confs_gives_for_glue() -> None:
    """glue.tf spells the Iceberg catalog out; common.catalog_confs is what the code expects."""
    text = (GLUE / "glue.tf").read_text()
    block = re.search(r"spark_confs = \[(.*?)\]", text, re.S)
    assert block
    in_tf = re.findall(r'"([^"]+)"', block.group(1))
    expected = common.catalog_confs("glue", "WAREHOUSE")
    in_tf_dict = dict(item.split("=", 1) for item in in_tf)
    in_tf_dict = {k: v.replace("${local.warehouse}", "WAREHOUSE") for k, v in in_tf_dict.items()}
    assert in_tf_dict == expected


def test_default_arguments_match_what_glue_entry_and_the_jobs_parse() -> None:
    text = (GLUE / "glue.tf").read_text()
    for arg in (
        "--job",
        "--warehouse",
        "--results-dir",
        "--datalake-formats",
        "--conf",
        "--extra-py-files",
    ):
        assert f'"{arg}"' in text
    # each flag the jobs would receive exists in the job's parser
    import subprocess
    import sys

    for module in ("batch.spark.glue_entry", "batch.spark.csv_to_iceberg", "batch.spark.features"):
        help_text = subprocess.run(
            [sys.executable, "-m", module, "--help"], capture_output=True, text=True, check=True
        ).stdout
        assert "--job" in help_text or "--warehouse" in help_text


# --- Makefile targets ----------------------------------------------------------------------------


def _recipe(target: str) -> str:
    makefile = (ROOT / "Makefile").read_text()
    match = re.search(rf"^{target}:.*?(?=\n\n|\Z)", makefile, re.DOTALL | re.MULTILINE)
    assert match, f"{target} not found"
    return match.group(0)


@pytest.mark.parametrize(
    "target", ["cloud-glue-up", "cloud-glue-down", "cloud-glue-run", "cloud-glue-validate"]
)
def test_aws_targets_need_a_terminal_and_never_skip_the_prompt(target: str) -> None:
    makefile = (ROOT / "Makefile").read_text()
    recipe = _recipe(target)
    assert "-auto" + "-approve" not in recipe
    assert "[ -t 0 ]" in recipe or "tf_glue_guard" in recipe
    assert "[ -t 0 ]" in makefile
    assert "stub" not in recipe


def test_up_and_down_clear_terraform_cli_args_and_use_the_profile() -> None:
    for target, verb in (("cloud-glue-up", "apply"), ("cloud-glue-down", "destroy")):
        recipe = _recipe(target)
        assert f"-u TF_CLI_ARGS_{verb}" in recipe
        assert f"terraform -chdir=$(TF_GLUE) {verb}" in recipe
        assert "AWS_PROFILE=$(AML_AWS_PROFILE)" in recipe


# --- ops/cloud_glue.py ---------------------------------------------------------------------------


def test_run_arguments_per_job() -> None:
    raw = cloud_glue.run_arguments("csv_to_iceberg", "hi_large", "bkt")
    assert raw == {
        "--ds": "hi_large",
        "--namespace": "aml_hi_large",
        "--trans": "s3://bkt/landing/hi_large/HI-Large_Trans.csv",
    }
    assert cloud_glue.run_arguments("features", "hi_small", "bkt") == {
        "--ds": "hi_small",
        "--namespace": "aml_hi_small",
    }


@pytest.mark.parametrize(("job", "ds"), [("nope", "hi_small"), ("features", "hi_medium")])
def test_run_arguments_refuse_unknown_job_or_dataset(job: str, ds: str) -> None:
    with pytest.raises(ValueError):
        cloud_glue.run_arguments(job, ds, "bkt")


def test_cost_ceiling_is_workers_times_timeout_times_the_dpu_rate() -> None:
    # 10 DPU x 1.5 h x 0.44 = 6.60
    assert cloud_glue.cost_ceiling_usd(10, 90) == Decimal("6.60")
    assert cloud_glue.cost_from_dpu_seconds(36_000) == Decimal("4.40")  # 10 DPU-hours


def test_run_record_keeps_what_the_run_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cloud_glue, "_git_sha", lambda: "a" * 40)
    run = {
        "JobName": "aml-features",
        "Id": "jr_1",
        "JobRunState": "SUCCEEDED",
        "ExecutionTime": 600,
        "DPUSeconds": 7200.0,
        "WorkerType": "G.1X",
        "NumberOfWorkers": 10,
    }
    rec = cloud_glue.run_record(run, job="features", ds="hi_small", arguments={"--ds": "hi_small"})
    assert rec["state"] == "SUCCEEDED" and rec["dpu_seconds"] == 7200.0
    assert rec["cost_usd_from_dpu_seconds"] == "0.88"  # 2 DPU-hours x 0.44
    no_dpu = cloud_glue.run_record(
        {"JobRunState": "FAILED"}, job="features", ds="hi_small", arguments={}
    )
    assert no_dpu["cost_usd_from_dpu_seconds"] is None  # no figure is made up when the run has none


def test_athena_single_row_parser() -> None:
    results = {
        "ResultSet": {
            "Rows": [
                {"Data": [{"VarCharValue": "n_rows"}, {"VarCharValue": "n_laundering"}]},
                {"Data": [{"VarCharValue": "5078345"}, {"VarCharValue": "5177"}]},
            ]
        }
    }
    assert cloud_glue.parse_athena_single_row(results) == {
        "n_rows": "5078345",
        "n_laundering": "5177",
    }


def test_confirm_refuses_without_a_terminal() -> None:
    with pytest.raises(SystemExit, match="interactive terminal"):
        cloud_glue.confirm(["x"], stdin=io.StringIO(""))


def test_confirm_needs_the_word_yes(monkeypatch: pytest.MonkeyPatch) -> None:
    class Tty(io.StringIO):
        def isatty(self) -> bool:
            return True

    monkeypatch.setattr("builtins.input", lambda _="": "y")
    with pytest.raises(SystemExit, match="not confirmed"):
        cloud_glue.confirm(["x"], stdin=Tty())
    monkeypatch.setattr("builtins.input", lambda _="": "yes")
    cloud_glue.confirm(["x"], stdin=Tty())  # no exception


def test_small_dataset_runs_are_capped_below_the_job_settings() -> None:
    assert cloud_glue.run_limits("hi_small", 10, 90) == (5, 30)
    assert cloud_glue.run_limits("hi_large", 10, 90) == (10, 90)
    assert cloud_glue.run_limits("hi_small", 3, 20) == (3, 20)  # never raised above the job's own


def test_active_runs_lists_only_unfinished_ones() -> None:
    answer = {
        "JobRuns": [
            {"Id": "a", "JobRunState": "RUNNING"},
            {"Id": "b", "JobRunState": "SUCCEEDED"},
            {"Id": "c", "JobRunState": "STARTING"},
        ]
    }
    assert cloud_glue.active_runs(answer) == ["a", "c"]
    assert cloud_glue.active_runs({}) == []
    assert "EXPIRED" in cloud_glue.TERMINAL


def test_role_cannot_create_databases_and_the_job_names_match() -> None:
    code = (GLUE / "iam.tf").read_text()
    assert "glue:CreateDatabase" not in code and "glue:UpdateDatabase" not in code
    assert set(cloud_glue.JOB_NAMES) == {"aml-csv-to-iceberg", "aml-features"}
    assert all(f'"{n}"' in (GLUE / "glue.tf").read_text() for n in cloud_glue.JOB_NAMES)


def test_down_target_checks_for_active_runs_and_survives_a_missing_zip() -> None:
    recipe = _recipe("cloud-glue-down")
    assert "ops.cloud_glue running" in recipe
    assert "aml_code.zip" in recipe  # the placeholder


# --- config files, results to S3, log retention (M09 5b follow-up) ------------------------------


def test_the_jobs_ship_exactly_the_files_the_code_reads() -> None:
    tf = _tf()
    names = {"spec.yaml", "fx_rates.yaml", "feature_names_v1.txt", "bank_a.yaml"}
    assert all(f'"{n}"' in (GLUE / "s3.tf").read_text() for n in names)
    assert '"--extra-files"' in tf and "aws_s3_object.config" in tf
    makefile = (ROOT / "Makefile").read_text()
    listed = re.search(r"^GLUE_CONFIG_FILES := (.*)$", makefile, re.MULTILINE)
    assert listed and {Path(p).name for p in listed.group(1).split()} == names
    for path in listed.group(1).split():
        assert (ROOT / path).is_file()  # each is a committed file `git show HEAD:<path>` can read


def test_down_makes_placeholders_for_the_config_files_too() -> None:
    assert "GLUE_CONFIG_FILES" in _recipe("cloud-glue-down")
    assert "GLUE_CONFIG_FILES" in _recipe("cloud-glue-package")


def test_results_go_to_s3_and_the_role_can_only_write_them() -> None:
    glue_tf = (GLUE / "glue.tf").read_text()
    assert re.search(r'"--results-dir"\s*=\s*"s3://\$\{aws_s3_bucket\.glue\.id\}/results"', glue_tf)
    iam = (GLUE / "iam.tf").read_text()
    block = re.search(r'sid\s*=\s*"WriteResults"(.*?)\n  \}', iam, re.S)
    assert block and '["s3:PutObject"]' in block.group(1) and "/results/*" in block.group(1)


def test_glue_log_groups_expire_after_14_days_and_are_owned_by_this_root() -> None:
    logs = (GLUE / "logs.tf").read_text()
    assert '"/aws-glue/jobs/output"' in logs and '"/aws-glue/jobs/error"' in logs
    assert "retention_in_days = var.log_retention_days" in logs
    variables = (GLUE / "variables.tf").read_text()
    assert re.search(r'variable "log_retention_days" \{.*?default\s*=\s*14', variables, re.S)
    assert "aws_cloudwatch_log_group.glue" in (GLUE / "glue.tf").read_text()


def test_job_result_is_fetched_from_where_the_job_uploads_it() -> None:
    assert cloud_glue.result_key("csv_to_iceberg", "hi_small") == "results/hi_small/ingest.json"
    assert cloud_glue.result_key("features", "hi_large") == "results/hi_large/features.json"


def test_down_check_tolerates_jobs_that_were_never_created(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import subprocess

    def missing(*_: str, **__: object) -> None:
        raise subprocess.CalledProcessError(254, "aws", stderr="EntityNotFoundException: no job")

    monkeypatch.setattr(cloud_glue, "_aws", missing)
    cloud_glue.check_no_active_runs()  # no exception

    def other(*_: str, **__: object) -> None:
        raise subprocess.CalledProcessError(255, "aws", stderr="ExpiredToken")

    monkeypatch.setattr(cloud_glue, "_aws", other)
    with pytest.raises(subprocess.CalledProcessError):
        cloud_glue.check_no_active_runs()


def test_log_groups_are_off_by_default_in_a_shared_account() -> None:
    assert "var.manage_log_groups" in (GLUE / "logs.tf").read_text()
    assert re.search(
        r'variable "manage_log_groups" \{.*?default\s*=\s*false',
        (GLUE / "variables.tf").read_text(),
        re.S,
    )


def test_start_job_run_passes_the_worker_type_with_the_worker_count() -> None:
    """AWS rejects --number-of-workers without --worker-type (the first HI-Large start failed)."""
    for ds, job_workers, job_timeout in (("hi_large", 10, 90), ("hi_small", 10, 90)):
        workers, timeout = cloud_glue.run_limits(ds, job_workers, job_timeout)
        args = cloud_glue.start_job_run_args(
            "aml-features", cloud_glue.run_arguments("features", ds, "bkt"), workers, timeout
        )
        assert args[args.index("--worker-type") + 1] == "G.1X"
        assert args[args.index("--number-of-workers") + 1] == str(workers)
        assert args[args.index("--timeout") + 1] == str(timeout)
    assert (5, 30) == cloud_glue.run_limits(
        "hi_small", 10, 90
    )  # the capped count still flows through


def test_worker_type_constant_is_the_one_the_jobs_are_defined_with() -> None:
    assert f'worker_type       = "{cloud_glue.WORKER_TYPE}"' in (GLUE / "glue.tf").read_text()


def test_aws_errors_are_printed_not_hidden_behind_an_exit_code(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import subprocess

    def boom(cmd: list[str], **_: object) -> None:
        raise subprocess.CalledProcessError(
            254, cmd, stderr="InvalidInputException: no worker type"
        )

    monkeypatch.setattr(subprocess, "run", boom)
    with pytest.raises(subprocess.CalledProcessError):
        cloud_glue._aws("glue", "start-job-run")
    err = capsys.readouterr().err
    assert "InvalidInputException: no worker type" in err and "254" in err
    with pytest.raises(subprocess.CalledProcessError):
        cloud_glue._aws("glue", "get-job-runs", quiet=True)
    assert capsys.readouterr().err == ""  # an expected failure stays quiet


# --- features job: shuffle partitions and Glue's S3 shuffle ---------------------------------------


def test_features_job_alone_gets_shuffle_partitions_and_s3_shuffle() -> None:
    glue_tf = (GLUE / "glue.tf").read_text()
    assert 'each.key == "features" ? { "--write-shuffle-files-to-s3" = "true" } : {}' in glue_tf
    assert 'each.key == "features" ? local.features_confs : []' in glue_tf
    assert "spark.sql.shuffle.partitions=${var.features_shuffle_partitions}" in glue_tf
    assert "spark.shuffle.glue.s3ShuffleBucket=s3://${aws_s3_bucket.glue.id}/shuffle" in glue_tf
    assert re.search(
        r'variable "features_shuffle_partitions".*?default\s*=\s*512',
        (GLUE / "variables.tf").read_text(),
        re.S,
    )


def test_shuffle_prefix_is_writable_by_the_role_and_expires() -> None:
    iam = (GLUE / "iam.tf").read_text()
    block = re.search(r'sid = "ReadWriteShuffle".*?resources\s*=\s*\[(.*?)\]', iam, re.S)
    assert block and "/shuffle/*" in block.group(1)
    for action in ("s3:GetObject", "s3:PutObject", "s3:DeleteObject"):
        assert action in iam.split('sid = "ReadWriteShuffle"')[1].split("}")[0]
    s3 = (GLUE / "s3.tf").read_text()
    assert re.search(r'expire-shuffle-after-2-days.*?prefix = "shuffle/".*?days = 2', s3, re.S)


def test_glue_session_keeps_the_jobs_shuffle_partitions_unless_env_overrides(monkeypatch) -> None:
    from unittest import mock

    monkeypatch.setenv("AML_RUNTIME", "glue")
    session = mock.MagicMock()
    with mock.patch.object(common.SparkSession, "builder") as builder:
        builder.appName.return_value.getOrCreate.return_value = session
        monkeypatch.delenv("AML_SPARK_SHUFFLE", raising=False)
        common.get_spark("t")
        keys = [c.args[0] for c in session.conf.set.call_args_list]
        assert "spark.sql.shuffle.partitions" not in keys
        monkeypatch.setenv("AML_SPARK_SHUFFLE", "7")
        common.get_spark("t")
        assert mock.call("spark.sql.shuffle.partitions", "7") in session.conf.set.call_args_list
