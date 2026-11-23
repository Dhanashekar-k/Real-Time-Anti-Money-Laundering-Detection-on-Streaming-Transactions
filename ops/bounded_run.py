"""One bounded run of the feature job over an already filled input (parity and restart, M04).

    fill `<prefix>tx.canonical` (ops.scratch.ingest_range) -> run_bounded(...) -> Parquet + counts

The job is deployed with `--bounded` and idleness off unless the caller asks for the idleness
ablation (D18), polled for its counters while it runs, waited for, and its output is read with
`read_committed` into Parquet. `on_running(job_id, started_monotonic)` lets the restart test kill
the TaskManager while the job runs. A job that fails does not raise: the record carries the state
and Flink's root exception, so the results file says why.

NOT yet run against a job: the human-owned bodies of the job are still TODO.
"""

from __future__ import annotations

import hashlib
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ops import flink_job, scratch

COUNTERS = ("late_legs", "orphan_halves", "duplicates_dropped")


def jar_sha256() -> str:
    return hashlib.sha256(flink_job.JAR_ON_HOST.read_bytes()).hexdigest()


def run_bounded(
    *,
    label: str,
    prefix: str,
    out_prefix: str,
    mode: str,
    checkpoint: str,
    idleness_ms: int,
    ooo_ms: int | None,
    parallelism: int | None,
    n_features: int,
    out_dir: Path,
    brokers: str,
    timeout_s: float,
    on_running: Callable[[str, float], Any] | None = None,
) -> dict[str, Any]:
    from eval.m04_parity import consume_vectors

    created = scratch.output_topics(out_prefix)
    scratch.create_topics(created, brokers)
    job_args = flink_job.build_job_args(
        mode=mode,
        checkpoint_ms=flink_job.parse_interval_ms(checkpoint),
        run_id=f"{out_prefix}{label}".replace(".", "-"),
        topic_prefix=prefix,
        output_prefix=out_prefix,
        bounded=True,
        idleness_ms=idleness_ms,
        ooo_ms=ooo_ms,
        parallelism=parallelism,
    )
    record: dict[str, Any] = {
        "label": label,
        "mode": mode,
        "checkpoint": checkpoint,
        "idleness_ms": idleness_ms,
        "output_prefix": out_prefix,
        "job_arguments": job_args,
        "output_topics": sorted(created),
    }
    started_wall = time.time()
    started = time.monotonic()
    job_id = flink_job.deploy(job_args)
    record["job_id"] = job_id
    poller = flink_job.MetricsPoller(job_id, COUNTERS).start()
    try:
        if on_running is not None:
            record["on_running"] = on_running(job_id, started)
        try:
            record["job_state"] = flink_job.wait_finished(job_id, timeout_s)
        except flink_job.JobFailed as exc:
            record["job_state"] = "FAILED"
            record["job_error"] = str(exc)
        except TimeoutError as exc:
            record["job_state"] = "TIMEOUT"
            record["job_error"] = str(exc)
    finally:
        poller.stop()
    record["job_seconds"] = round(time.monotonic() - started, 3)
    record["started_at_epoch_s"] = started_wall
    record["checkpoints"] = flink_job.checkpoint_counts(job_id)
    record["metrics"] = {
        "source": "flink REST, polled every 2 s while the job ran (largest value seen)",
        "samples": poller.samples,
        "readable_samples": poller.readable,
        "counters": poller.best,
    }
    record["tx_late_messages"] = scratch.count_committed(f"{out_prefix}tx.late", brokers)
    if record["job_state"] == "FINISHED":
        record["consumed"] = consume_vectors(
            f"{out_prefix}tx.features", n_features, out_dir, brokers
        )
    return record
