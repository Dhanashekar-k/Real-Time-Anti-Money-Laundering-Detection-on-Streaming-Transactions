"""The Glue stage of M09 (5b), behind `make cloud-glue-run` and `make cloud-glue-validate`.

    python -m ops.cloud_glue run --job csv_to_iceberg|features --ds hi_small|hi_large
    python -m ops.cloud_glue validate --ds hi_small|hi_large

Both CALL AWS and cost money (Glue DPU-hours; Athena bytes scanned), so each shows what it is
about to do and waits for you to type `yes` on a terminal. Nothing here applies Terraform: that is
`make cloud-glue-up`. The AWS CLI does the calls (profile `stream-aml`, region us-east-2, D35).

What they write (CLAUDE.md rule 1: numbers come from files written by scripts):
  results/M09/<ds>/glue_<job>.json     the job run's own record (state, seconds, DPU-seconds) and
                                       the dollar figure computed from DPU-seconds
  results/M09/<ds>/glue_validate.json  Athena row and laundering counts, next to the local run's

Not run on AWS yet: the code is unit-tested for argument building, parsing and the confirmation.
"""

import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
TF_GLUE = ROOT / "infra" / "terraform" / "glue"
REGION = "us-east-2"
PROFILE = os.environ.get("AML_AWS_PROFILE") or "stream-aml"
JOBS = ("csv_to_iceberg", "features")
DATASETS = ("hi_small", "hi_large")  # the databases infra/terraform/glue creates
# manual/03: "Glue bills $0.44 per DPU-hour, per second with a 1-minute minimum".
DPU_USD_PER_HOUR = Decimal("0.44")
TERMINAL = {"SUCCEEDED", "FAILED", "STOPPED", "ERROR", "TIMEOUT", "EXPIRED"}
ACTIVE = {"STARTING", "RUNNING", "STOPPING", "WAITING"}
JOB_NAMES = ("aml-csv-to-iceberg", "aml-features")  # glue.tf
# A rehearsal on the small dataset should never be allowed to bill like a HI-Large run, so its runs
# are capped lower than the jobs' own settings: (workers, timeout in minutes). Chosen caps (D22's
# 5-worker fallback and a short timeout), not measured values; HI-Large uses the job's settings.
RUN_CAPS = {"hi_small": (5, 30)}
# The job's worker type (glue.tf). `start-job-run` takes --number-of-workers only together with
# --worker-type, and every run here, HI-Small's capped one included, uses the job's type.
WORKER_TYPE = "G.1X"
POLL_SECONDS = 30
CSV_NAMES = {"hi_small": "HI-Small_Trans.csv", "hi_large": "HI-Large_Trans.csv"}


# --- pure helpers (unit-tested) ------------------------------------------------------------------


def run_arguments(job: str, ds: str, bucket: str) -> dict[str, str]:
    """The per-run arguments for `start-job-run`; the rest are the job's default arguments."""
    if job not in JOBS:
        raise ValueError(f"job must be one of {JOBS}, got {job!r}")
    if ds not in DATASETS:
        raise ValueError(f"ds must be one of {DATASETS}, got {ds!r}")
    args = {"--ds": ds, "--namespace": f"aml_{ds}"}
    if job == "csv_to_iceberg":
        args["--trans"] = f"s3://{bucket}/landing/{ds}/{CSV_NAMES[ds]}"
    return args


def run_limits(ds: str, job_workers: int, job_timeout: int) -> tuple[int, int]:
    """Workers and timeout (minutes) for one run: the job's settings, lowered by the dataset cap."""
    cap_workers, cap_timeout = RUN_CAPS.get(ds, (job_workers, job_timeout))
    return min(job_workers, cap_workers), min(job_timeout, cap_timeout)


def start_job_run_args(
    name: str, arguments: Mapping[str, str], workers: int, timeout: int
) -> list[str]:
    """`aws glue start-job-run` arguments (--number-of-workers needs --worker-type with it)."""
    return [
        "glue",
        "start-job-run",
        "--job-name",
        name,
        "--arguments",
        json.dumps(arguments),
        "--worker-type",
        WORKER_TYPE,
        "--number-of-workers",
        str(workers),
        "--timeout",
        str(timeout),
    ]


def active_runs(job_runs: Mapping[str, Any]) -> list[str]:
    """Ids of the runs in a `get-job-runs` answer that are not finished."""
    return [r["Id"] for r in job_runs.get("JobRuns", []) if r.get("JobRunState") in ACTIVE]


def cost_ceiling_usd(workers: int, timeout_minutes: int) -> Decimal:
    """The most one run can bill: every worker (1 DPU each on G.1X) up to the timeout. A ceiling
    from the job's own settings, not an estimate of what a run will cost."""
    dpu_hours = Decimal(workers) * Decimal(timeout_minutes) / Decimal(60)
    return (dpu_hours * DPU_USD_PER_HOUR).quantize(Decimal("0.01"), ROUND_HALF_EVEN)


def cost_from_dpu_seconds(dpu_seconds: float) -> Decimal:
    return (Decimal(str(dpu_seconds)) / Decimal(3600) * DPU_USD_PER_HOUR).quantize(
        Decimal("0.01"), ROUND_HALF_EVEN
    )


def run_record(
    job_run: Mapping[str, Any], *, job: str, ds: str, arguments: Mapping[str, str]
) -> dict:
    """The result file's content from `aws glue get-job-run` output."""
    dpu = job_run.get("DPUSeconds")
    return {
        "job": job,
        "dataset": ds,
        "job_name": job_run.get("JobName"),
        "run_id": job_run.get("Id"),
        "state": job_run.get("JobRunState"),
        "error_message": job_run.get("ErrorMessage"),
        "started_on": job_run.get("StartedOn"),
        "completed_on": job_run.get("CompletedOn"),
        "execution_time_seconds": job_run.get("ExecutionTime"),
        "dpu_seconds": dpu,
        "cost_usd_from_dpu_seconds": str(cost_from_dpu_seconds(dpu)) if dpu is not None else None,
        "dpu_usd_per_hour": str(DPU_USD_PER_HOUR),
        "glue_version": job_run.get("GlueVersion"),
        "worker_type": job_run.get("WorkerType"),
        "number_of_workers": job_run.get("NumberOfWorkers"),
        "timeout_minutes": job_run.get("Timeout"),
        "arguments": dict(arguments),
        "git_sha": _git_sha(),
        "timestamp": datetime.now(UTC).isoformat(timespec="seconds"),
    }


def parse_athena_single_row(results: Mapping[str, Any]) -> dict[str, str | None]:
    """First data row of `get-query-results` as {column: value} (row 0 is the header)."""
    rows = results["ResultSet"]["Rows"]
    header = [c.get("VarCharValue") for c in rows[0]["Data"]]
    values = [c.get("VarCharValue") for c in rows[1]["Data"]]
    return dict(zip(header, values, strict=True))


def confirm(summary: Sequence[str], *, stdin: Any = None) -> None:
    """Show what is about to happen and require `yes` typed on a terminal (a pipe is refused)."""
    stdin = stdin or sys.stdin
    if not stdin.isatty():
        raise SystemExit("needs an interactive terminal to type 'yes' (stdin is not a TTY)")
    print("\n".join(["This will call AWS and may bill:", *[f"  {line}" for line in summary]]))
    if input("Type 'yes' to continue: ").strip() != "yes":
        raise SystemExit("not confirmed, nothing was done")


# --- AWS calls (thin) ----------------------------------------------------------------------------


def _git_sha() -> str:
    return subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout.strip()


def _aws(*args: str, quiet: bool = False) -> Any:
    cmd = ["aws", "--profile", PROFILE, "--region", REGION, "--output", "json", *args]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    except subprocess.CalledProcessError as exc:
        # capture_output hides AWS's own message behind a bare exit code: show it, then re-raise.
        # quiet=True is for a call whose failure the caller handles as an expected answer.
        if not quiet:
            print(f"aws {' '.join(args[:2])} failed (exit {exc.returncode}):", file=sys.stderr)
            print((exc.stderr or "").strip() or "(no stderr)", file=sys.stderr)
        raise
    return json.loads(out) if out.strip() else None


def _terraform_outputs() -> dict[str, Any]:
    out = subprocess.run(
        ["terraform", f"-chdir={TF_GLUE}", "output", "-json"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return {k: v["value"] for k, v in json.loads(out).items()}


def _write(path: Path, doc: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=2, sort_keys=True, default=str) + "\n")


RESULT_FILES = {"csv_to_iceberg": "ingest.json", "features": "features.json"}


def result_key(job: str, ds: str) -> str:
    """Where the job uploads its own result JSON (`--results-dir s3://<bucket>/results`)."""
    return f"results/{ds}/{RESULT_FILES[job]}"


def _fetch_result(job: str, ds: str, bucket: str, results_dir: Path) -> None:
    """Copy the job's result JSON out of the bucket: `cloud-glue-down` deletes the bucket."""
    dest = results_dir / ds / f"glue_{job}_result.json"
    dest.parent.mkdir(parents=True, exist_ok=True)
    try:
        _aws("s3api", "get-object", "--bucket", bucket, "--key", result_key(job, ds), str(dest))
    except subprocess.CalledProcessError as exc:
        print(f"WARNING: could not fetch {result_key(job, ds)} (exit {exc.returncode}, see above)")
        print("copy it by hand before cloud-glue-down, or the job's own counts are lost")
        return
    print(f"job result copied to {dest}")


def run_job(job: str, ds: str, results_dir: Path) -> dict[str, Any]:
    out = _terraform_outputs()
    arguments = run_arguments(job, ds, out["bucket"])
    name = out["job_names"][job]
    workers, timeout = run_limits(
        ds, int(out["number_of_workers"]), int(out["job_timeout_minutes"])
    )
    confirm(
        [
            f"start Glue job {name} on {ds}: {workers} x G.1X, timeout {timeout} min, 0 retries",
            f"billing ceiling for one run: ${cost_ceiling_usd(workers, timeout)} "
            f"({workers} DPU x {timeout} min x ${DPU_USD_PER_HOUR}/DPU-hour; "
            "a ceiling, not an estimate)",
            f"arguments: {json.dumps(arguments)}",
        ]
    )
    run_id = _aws(*start_job_run_args(name, arguments, workers, timeout))["JobRunId"]
    print(f"started {name} run {run_id}")
    try:
        while True:
            time.sleep(POLL_SECONDS)
            run = _aws("glue", "get-job-run", "--job-name", name, "--run-id", run_id)["JobRun"]
            print(f"  {run['JobRunState']}")
            if run["JobRunState"] in TERMINAL:
                break
    except (KeyboardInterrupt, subprocess.CalledProcessError) as exc:
        # A failed poll (expired login, network) must not look like a finished run.
        why = "interrupted" if isinstance(exc, KeyboardInterrupt) else "the status call failed"
        raise SystemExit(
            f"stopped waiting ({why}); run {run_id} of {name} KEEPS RUNNING and billing until it "
            f"ends or times out ({timeout} min). Stop it with: "
            f"aws glue batch-stop-job-run --job-name {name} --job-run-ids {run_id}"
        ) from None
    record = run_record(run, job=job, ds=ds, arguments=arguments)
    _write(results_dir / ds / f"glue_{job}.json", record)
    if run["JobRunState"] == "SUCCEEDED":
        _fetch_result(job, ds, out["bucket"], results_dir)
    return record


def check_no_active_runs() -> None:
    """Exit 1 if either job has a run that is not finished (read-only; used before destroy)."""
    busy = {}
    for n in JOB_NAMES:
        try:
            answer = _aws(
                "glue", "get-job-runs", "--job-name", n, "--max-results", "20", quiet=True
            )
        except subprocess.CalledProcessError as exc:
            if "EntityNotFoundException" in (exc.stderr or ""):
                continue  # the job was never created (a partial apply): nothing can be running
            raise
        if ids := active_runs(answer):
            busy[n] = ids
    if busy:
        raise SystemExit(f"job runs still active, stop or wait before destroying: {busy}")
    print("no active Glue job runs")


QUERIES = {
    "raw_transactions": (
        "SELECT count(*) AS n_rows, sum(is_laundering) AS n_laundering FROM {db}.raw_transactions"
    ),
    "features_tx": (
        "SELECT count(*) AS n_rows, count(DISTINCT tx_id) AS n_distinct_tx_id FROM {db}.features_tx"
    ),
}


def _athena(query: str, workgroup: str) -> dict[str, Any]:
    qid = _aws(
        "athena", "start-query-execution", "--work-group", workgroup, "--query-string", query
    )["QueryExecutionId"]
    while True:
        time.sleep(3)
        ex = _aws("athena", "get-query-execution", "--query-execution-id", qid)["QueryExecution"]
        if ex["Status"]["State"] in {"SUCCEEDED", "FAILED", "CANCELLED"}:
            break
    if ex["Status"]["State"] != "SUCCEEDED":
        raise RuntimeError(f"Athena query {qid} {ex['Status']}: {query}")
    results = _aws("athena", "get-query-results", "--query-execution-id", qid)
    return {
        "query": query,
        "query_execution_id": qid,
        "data_scanned_bytes": ex.get("Statistics", {}).get("DataScannedInBytes"),
        "row": parse_athena_single_row(results),
    }


def validate(ds: str, results_dir: Path) -> dict[str, Any]:
    if ds not in DATASETS:
        raise ValueError(f"ds must be one of {DATASETS}, got {ds!r}")
    out = _terraform_outputs()
    cutoff = "the workgroup's per-query scan limit"
    confirm(
        [
            f"run {len(QUERIES)} Athena queries in workgroup {out['workgroup']} "
            f"on database aml_{ds}",
            f"Athena bills per TB scanned; each query is capped by {cutoff}",
        ]
    )
    db = f"aml_{ds}"
    answers = {t: _athena(q.format(db=db), out["workgroup"]) for t, q in QUERIES.items()}
    local = results_dir.parent / "M01" / ds / "ingest.json"
    reference = None
    if local.is_file():
        doc = json.loads(local.read_text())
        reference = {"file": str(local.relative_to(ROOT)), "rows": doc["rows"],
                     "laundering": doc["laundering"]}  # fmt: skip
    raw = answers["raw_transactions"]["row"]
    doc = {
        "dataset": ds,
        "database": db,
        "athena": answers,
        "local_reference": reference,
        "matches_local_reference": None
        if reference is None
        else (
            int(raw["n_rows"]) == reference["rows"]
            and int(raw["n_laundering"]) == reference["laundering"]
        ),  # fmt: skip
        "git_sha": _git_sha(),
        "timestamp": datetime.now(UTC).isoformat(timespec="seconds"),
    }
    _write(results_dir / ds / "glue_validate.json", doc)
    return doc


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    run_p = sub.add_parser("run", help="start one Glue job run and wait for it")
    run_p.add_argument("--job", required=True, choices=JOBS)
    run_p.add_argument("--ds", required=True, choices=DATASETS)
    sub.add_parser("running", help="fail if a Glue job run is still active (read-only)")
    val_p = sub.add_parser("validate", help="Athena row and laundering counts")
    val_p.add_argument("--ds", required=True, choices=DATASETS)
    for p in (run_p, val_p):
        p.add_argument("--results-dir", type=Path, default=ROOT / "results" / "M09")
    args = parser.parse_args(argv)
    if args.cmd == "running":
        check_no_active_runs()
        return
    if args.cmd == "run":
        rec = run_job(args.job, args.ds, args.results_dir)
        print(f"{rec['job_name']}: {rec['state']}, {rec['execution_time_seconds']} s, "
              f"{rec['dpu_seconds']} DPU-s, ${rec['cost_usd_from_dpu_seconds']}")  # fmt: skip
    else:
        doc = validate(args.ds, args.results_dir)
        print(json.dumps({t: a["row"] for t, a in doc["athena"].items()}, indent=2))


if __name__ == "__main__":
    main()
