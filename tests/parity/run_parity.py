"""M04 T6: Spark vs Flink feature parity over a replayed range (`make parity DS=hi_small`).

    uv run python tests/parity/run_parity.py --ds hi_small [--pacing asap]
        [--idleness-ablation-ms N]

Procedure (the BOUNDED-source path of D18):
  1. scratch topics with their own prefix; the compose connectors must be stopped;
  2. replay the range through the real replayer and the two real connectors into `tx.canonical`;
  3. only then deploy the job `--bounded`, idleness off, EOS: it stops by itself at the latest
     offsets and every source subtask ends with a MAX watermark;
  4. read `tx.features` with `read_committed` into Parquet;
  5. compare with Spark's `features_tx` in tx_id ranges (eval/m04_parity.py, gate D56: every row
     fully equal, bit for bit; late = 0; orphans = 0);
  6. optional idleness ablation (D18): the same input read again with idleness ON, not gated.
Writes results/M04/<ds>/parity.json (also on failure, with the reason). Exit 1 unless it passes.

NOT yet run against a job: the human-owned bodies of the job are still TODO. The REST counters
(late_legs, orphan_halves, duplicates_dropped) are read while the job runs; their metric ids have
not been seen on a live job, so a counter that cannot be read is reported as unavailable (None),
and the gate also uses what does not depend on them: the `tx.late` topic and the missing rows.
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from batch.spark import common  # noqa: E402
from eval import m04_parity as P  # noqa: E402
from ops import bounded_run, flink_job, scratch  # noqa: E402
from stream.replayer.replayer import parse_range  # noqa: E402
from stream.settings import BROKERS  # noqa: E402

ROOT = common.ROOT
FEATURE_NAMES = (ROOT / "features" / "feature_names_v1.txt").read_text().split()
FULL_RANGE = {"hi_small": ("2022-09-01", "2022-09-19")}  # all 18 days (eda.json per_day)


def compare_run(dataset: str, directory: Path, lo: int, hi: int, total_messages: int) -> dict:
    """Compare a consumed Parquet directory with `features_tx` in tx_id ranges and merge."""
    reports = []
    for a, b in P.id_chunks(lo, hi):
        flink = P.load_flink_parquet(directory, FEATURE_NAMES, a, b)
        spark = P.load_spark_features(dataset, FEATURE_NAMES, a, b)
        reports.append(P.compare(flink, spark, FEATURE_NAMES))
    merged = P.merge_reports(reports)
    outside = total_messages - merged["rows_flink"]
    merged["rows_outside_the_range"] = outside
    if outside:  # vectors for tx_ids the range does not contain are extra rows
        merged["extra_in_flink"]["count"] += outside
        merged["passed"] = False
    return merged


def gate(run: dict, comparison: dict | None) -> list[str]:
    """Why the run did not pass (empty list = passed)."""
    why = []
    if run["job_state"] != "FINISHED":
        why.append(f"the job ended {run['job_state']}: {run.get('job_error', '')[:300]}")
    if comparison is None:
        why.append("no comparison (the job produced no output to read)")
    elif not comparison["passed"]:
        why.append("the comparison did not pass (see comparison)")
    if run["tx_late_messages"]:
        why.append(f"{run['tx_late_messages']} message(s) on tx.late (late must be 0)")
    for name in ("late_legs", "orphan_halves"):
        value = run["metrics"]["counters"].get(name)
        if value:
            why.append(f"{name} = {value} (must be 0)")
    return why


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ds", default="hi_small", choices=sorted(FULL_RANGE))
    parser.add_argument("--from", dest="frm")
    parser.add_argument("--to")
    parser.add_argument("--pacing", default="asap", help="asap | rate:N (total msgs/s) | speedup:S")
    parser.add_argument("--mode", default="eos", choices=["eos", "alo"])
    parser.add_argument("--ckpt", default="5s")
    parser.add_argument("--ooo-ms", type=int)
    parser.add_argument("--parallelism", type=int)
    parser.add_argument("--idleness-ablation-ms", type=int, help="also run with idleness ON")
    parser.add_argument("--timeout", type=float, default=7200.0)
    parser.add_argument("--keep", action="store_true", help="keep the scratch topics and Parquet")
    parser.add_argument("--allow-dirty", action="store_true", help="the result file says so")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)

    common.require_data_root()
    if common.git_dirty() and not args.allow_dirty:
        parser.error(
            "the working tree has uncommitted code changes (D46): commit, or --allow-dirty"
        )
    frm, to = args.frm or FULL_RANGE[args.ds][0], args.to or FULL_RANGE[args.ds][1]
    frm_ms, to_ms = parse_range(frm, to)
    lo, hi, n_rows = P.spark_id_range(args.ds, frm_ms, to_ms)
    if flink_job.feature_jobs(states=flink_job.LIVE_STATES):
        parser.error("a feature job is live on the cluster: make flink-stop")

    prefix = f"par{int(time.time())}."
    work = ROOT / "var" / "m04_parity" / prefix.rstrip(".")
    scratch.create_topics(scratch.input_topics(prefix), BROKERS)
    doc: dict = {
        "dataset": args.ds,
        "gate": (
            "D56: every row fully equal (bit for bit), no missing/extra/duplicate tx_id, "
            "late 0, orphans 0"
        ),
        "range": {
            "from": frm,
            "to": to,
            "first_tx_id": lo,
            "last_tx_id_exclusive": hi,
            "rows": n_rows,
        },
    }
    created = list(scratch.input_topics(prefix))
    try:
        doc["ingest"] = scratch.ingest_range(prefix, frm, to, args.pacing, work / "ingest")
        doc["config"] = {
            "mode": args.mode,
            "checkpoint": args.ckpt,
            "idleness_ms": 0,
            "ooo_ms": args.ooo_ms if args.ooo_ms is not None else "job default (JobConfig.java)",
            "bounded": True,
            "jar_sha256": bounded_run.jar_sha256(),
            "flink_image": "flink:1.20.5-java17",
            "taskmanager_memory_bytes": flink_job.taskmanager_memory(),
            "FLINK_TM_MANAGED_SIZE_env": os.environ.get("FLINK_TM_MANAGED_SIZE"),
            "topic_prefix": prefix,
            "n_features": len(FEATURE_NAMES),
        }
        # registered BEFORE the call: run_bounded creates them before it deploys, so a failure at or
        # after deploy must still delete them (found by the first smoke run)
        created += list(scratch.output_topics(prefix))
        run = bounded_run.run_bounded(
            label="main", prefix=prefix, out_prefix=prefix, mode=args.mode, checkpoint=args.ckpt,
            idleness_ms=0, ooo_ms=args.ooo_ms, parallelism=args.parallelism,
            n_features=len(FEATURE_NAMES), out_dir=work / "main", brokers=BROKERS,
            timeout_s=args.timeout,
        )  # fmt: skip
        doc["job"] = run
        comparison = None
        if run["job_state"] == "FINISHED":
            comparison = compare_run(args.ds, work / "main", lo, hi, run["consumed"]["messages"])
        doc["comparison"] = comparison
        if args.idleness_ablation_ms:
            abl_prefix = f"{prefix}abl."
            created += list(scratch.output_topics(abl_prefix))
            abl = bounded_run.run_bounded(
                label="abl", prefix=prefix, out_prefix=abl_prefix, mode=args.mode,
                checkpoint=args.ckpt, idleness_ms=args.idleness_ablation_ms, ooo_ms=args.ooo_ms,
                parallelism=args.parallelism, n_features=len(FEATURE_NAMES),
                out_dir=work / "abl", brokers=BROKERS, timeout_s=args.timeout,
            )  # fmt: skip
            abl_cmp = None
            if abl["job_state"] == "FINISHED":
                abl_cmp = compare_run(args.ds, work / "abl", lo, hi, abl["consumed"]["messages"])
            doc["idleness_ablation"] = {
                "idleness_ms": args.idleness_ablation_ms,
                "gated": False,
                "job": abl,
                "rows_fully_equal": abl_cmp and abl_cmp["rows_fully_equal"],
                "rows_compared": abl_cmp and abl_cmp["rows_compared"],
                "missing_in_flink": abl_cmp and abl_cmp["missing_in_flink"]["count"],
                "tx_late_messages": abl["tx_late_messages"],
            }
        why = gate(run, comparison)
        doc["passed"] = not why
        doc["why_not_passed"] = why
    except Exception as exc:  # noqa: BLE001 - the file must say why a run did not complete
        doc["passed"] = False
        doc["why_not_passed"] = [f"the harness stopped: {type(exc).__name__}: {exc}"]
    finally:
        if not args.keep:
            scratch.delete_topics(created, BROKERS)
            shutil.rmtree(work, ignore_errors=True)
    doc.update(common.provenance())
    out = args.out or ROOT / "results" / "M04" / args.ds / "parity.json"
    common.write_json(out, doc)
    print(f"wrote {out}: passed={doc['passed']} {doc['why_not_passed']}")
    return 0 if doc["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
