"""M04 T7: does the job survive a TaskManager kill with exactly-once output? (`make restart-test`)

    uv run python tests/parity/run_restart.py --ds hi_small [--runs 5] [--alo-runs 1]

Procedure (bounded source, D18): replay 2022-09-01..03 once into scratch topics; run the job CLEAN
(baseline: its output must equal Spark's, and its duration sets the kill window); then, for
each run, start the same bounded job on the same input into its own output topics, `docker kill` the
TaskManager at a random moment of the middle 60% of the baseline's duration, bring it back (the
restart policy if it comes by itself within a few seconds, otherwise `docker start`; which one
happened is recorded), and let the job recover from its last checkpoint and finish.
For each run: every input tx_id exactly once under `read_committed`, every value equal to the
baseline's, and the job really restored from a checkpoint (else the run does not count).
5 EOS runs must pass; then ALO runs record their duplicates (expected there).
Writes results/M04/<ds>/restart.json. Exit code 1 unless it passes.

NOT yet run against a job: the human-owned bodies of the job are still TODO. Flink's default restart
strategy with checkpointing on is fixed-delay with unlimited attempts; this is to be confirmed on
the first run, and a run that restored nothing is reported as invalid, not as a pass.
"""

from __future__ import annotations

import argparse
import os
import random
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import numpy as np  # noqa: E402
import pyarrow.dataset as pads  # noqa: E402

from batch.spark import common  # noqa: E402
from eval import m04_parity as P  # noqa: E402
from eval import m04_restart as R  # noqa: E402
from eval.m04_exactly_once import exactly_once_report  # noqa: E402
from ops import bounded_run, flink_job, scratch  # noqa: E402
from stream.replayer.replayer import parse_range  # noqa: E402
from stream.settings import BROKERS  # noqa: E402

ROOT = common.ROOT
NAMES = (ROOT / "features" / "feature_names_v1.txt").read_text().split()
DAYS = ("2022-09-01", "2022-09-03")


def ids_in(directory: Path) -> list[int]:
    table = pads.dataset(str(directory), format="parquet").to_table(columns=["tx_id"])
    return table.column("tx_id").to_numpy(zero_copy_only=False).astype(np.int64).tolist()


def compare_to(directory: Path, reference: Path | None, dataset: str, lo: int, hi: int, total: int):
    """Compare `directory` with Spark (reference None) or with another Parquet directory."""
    reports = []
    for a, b in P.id_chunks(lo, hi):
        mine = P.load_flink_parquet(directory, NAMES, a, b)
        other = (
            P.load_spark_features(dataset, NAMES, a, b)
            if reference is None
            else P.load_flink_parquet(reference, NAMES, a, b)
        )
        reports.append(P.compare(mine, other, NAMES))
    merged = P.merge_reports(reports)
    outside = total - merged["rows_flink"]
    if outside:
        merged["extra_in_flink"]["count"] += outside
    return merged


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ds", default="hi_small", choices=["hi_small"])
    parser.add_argument("--pacing", default="asap")
    parser.add_argument("--runs", type=int, default=5, help="EOS runs with a kill")
    parser.add_argument("--alo-runs", type=int, default=1)
    parser.add_argument("--ckpt", default="5s")
    parser.add_argument("--seed", type=int, default=4)
    parser.add_argument("--grace-s", type=float, default=8.0)
    parser.add_argument("--timeout", type=float, default=3600.0)
    parser.add_argument("--keep", action="store_true")
    parser.add_argument("--allow-dirty", action="store_true")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)

    common.require_data_root()
    if common.git_dirty() and not args.allow_dirty:
        parser.error(
            "the working tree has uncommitted code changes (D46): commit, or --allow-dirty"
        )
    if flink_job.feature_jobs(states=flink_job.LIVE_STATES):
        parser.error("a feature job is live on the cluster: make flink-stop")
    frm_ms, to_ms = parse_range(*DAYS)
    lo, hi, n_rows = P.spark_id_range(args.ds, frm_ms, to_ms)
    prefix = f"rst{int(time.time())}."
    work = ROOT / "var" / "m04_restart" / prefix.rstrip(".")
    rng = random.Random(args.seed)
    nf = len(NAMES)
    created = list(scratch.input_topics(prefix))
    scratch.create_topics(scratch.input_topics(prefix), BROKERS)
    doc: dict = {
        "dataset": args.ds,
        "range": {
            "from": DAYS[0],
            "to": DAYS[1],
            "first_tx_id": lo,
            "last_tx_id_exclusive": hi,
            "rows": n_rows,
        },
        "seed": args.seed,
        "kill_window_fraction_of_baseline": list(R.KILL_WINDOW),
    }
    judged = []
    try:
        doc["ingest"] = scratch.ingest_range(prefix, *DAYS, args.pacing, work / "ingest")
        doc["config"] = {
            "checkpoint": args.ckpt,
            "idleness_ms": 0,
            "bounded": True,
            "jar_sha256": bounded_run.jar_sha256(),
            "taskmanager_memory_bytes": flink_job.taskmanager_memory(),
            "FLINK_TM_MANAGED_SIZE_env": os.environ.get("FLINK_TM_MANAGED_SIZE"),
            "topic_prefix": prefix,
        }
        base_prefix = f"{prefix}base."
        created += list(scratch.output_topics(base_prefix))  # before the call: see run_parity.py
        base = bounded_run.run_bounded(
            label="base", prefix=prefix, out_prefix=base_prefix, mode="eos", checkpoint=args.ckpt,
            idleness_ms=0, ooo_ms=None, parallelism=None, n_features=nf, out_dir=work / "base",
            brokers=BROKERS, timeout_s=args.timeout,
        )  # fmt: skip
        doc["baseline"] = base
        if base["job_state"] != "FINISHED":
            raise RuntimeError(
                f"the clean baseline run ended {base['job_state']}: {base.get('job_error')}"
            )
        doc["baseline_vs_spark"] = compare_to(
            work / "base", None, args.ds, lo, hi, base["consumed"]["messages"]
        )
        kill_after = R.choose_kill_time  # (rng, seconds) -> seconds; validated per run below
        schedule = [("eos", i + 1) for i in range(args.runs)] + [
            ("alo", i + 1) for i in range(args.alo_runs)
        ]
        runs = []
        for mode, index in schedule:
            out_prefix = f"{prefix}{mode}{index}."
            known = flink_job.taskmanager_ids()
            kill_at = kill_after(rng, base["job_seconds"])
            box: dict = {}

            def on_running(
                job_id: str, started: float, kill_at=kill_at, known=known, box=box
            ) -> dict:
                delay = kill_at - (time.monotonic() - started)
                if delay > 0:
                    time.sleep(delay)
                box["kill"] = R.kill_taskmanager(
                    args.grace_s,
                    wait_registered=lambda: flink_job.wait_new_taskmanager(known, 180.0),
                )
                box["kill"]["seconds_after_job_start"] = round(time.monotonic() - started, 3)
                return box["kill"]

            created += list(scratch.output_topics(out_prefix))
            run = bounded_run.run_bounded(
                label=f"{mode}{index}", prefix=prefix, out_prefix=out_prefix, mode=mode,
                checkpoint=args.ckpt, idleness_ms=0, ooo_ms=None, parallelism=None, n_features=nf,
                out_dir=work / f"{mode}{index}", brokers=BROKERS, timeout_s=args.timeout,
                on_running=on_running,
            )  # fmt: skip
            record = {"planned_kill_s": round(kill_at, 3), **run}
            if run["job_state"] == "FINISHED":
                directory = work / f"{mode}{index}"
                record["exactly_once"] = exactly_once_report(range(lo, hi), ids_in(directory))
                record["vs_baseline"] = compare_to(
                    directory, work / "base", args.ds, lo, hi, run["consumed"]["messages"]
                )
            else:
                record["exactly_once"] = {
                    "missing": n_rows,
                    "duplicates": 0,
                    "unexpected": 0,
                    "exactly_once": False,
                }
                record["vs_baseline"] = None
            verdict_input = {
                "mode": mode,
                "job_state": run["job_state"],
                "kill_happened": "on_running" in run,
                "checkpoints_restored": (run.get("checkpoints") or {}).get("restored", 0),
                "counters": (run.get("metrics") or {}).get("counters"),
                "exactly_once": record["exactly_once"],
                "vs_baseline": record["vs_baseline"]
                or {
                    "rows_compared": 0, "rows_fully_equal": 0,
                    "missing_in_flink": {"count": n_rows},
                    "extra_in_flink": {"count": 0}, "duplicate_rows_in_flink": 0,
                    "duplicate_ids_with_different_values": 0,
                },
            }  # fmt: skip
            record["verdict"] = R.judge_run(verdict_input)
            runs.append(record)
            judged.append(record["verdict"] | {"mode": mode})
        doc["runs"] = runs
        doc["summary"] = R.summarize(judged, required_eos=args.runs)
        baseline_counters = P.counter_failures(
            (doc["baseline"].get("metrics") or {}).get("counters"), zero=()
        )
        doc["passed"] = bool(
            doc["summary"]["passed"]
            and doc["baseline_vs_spark"]["passed"]
            and not baseline_counters
        )
        doc["why_not_passed"] = (
            []
            if doc["passed"]
            else ["see summary, baseline_vs_spark and runs[].verdict"]
            + [f"baseline: {w}" for w in baseline_counters]
        )
    except Exception as exc:  # noqa: BLE001 - the file must say why a run did not complete
        doc["passed"] = False
        doc["why_not_passed"] = [f"the harness stopped: {type(exc).__name__}: {exc}"]
        if judged:
            doc["summary"] = R.summarize(judged, required_eos=args.runs)
    finally:
        if not args.keep:
            scratch.delete_topics(created, BROKERS)
            shutil.rmtree(work, ignore_errors=True)
    doc.update(common.provenance())
    out = args.out or ROOT / "results" / "M04" / args.ds / "restart.json"
    common.write_json(out, doc)
    print(f"wrote {out}: passed={doc['passed']} {doc['why_not_passed']}")
    return 0 if doc["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
