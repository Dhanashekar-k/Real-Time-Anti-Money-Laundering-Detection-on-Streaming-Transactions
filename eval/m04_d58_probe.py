"""D58 probe: does the ALO output lose rows WITHOUT a TaskManager kill?

    uv run python -m eval.m04_d58_probe --ds hi_small [--keep]

The 5 EOS restart runs are exactly-once; the one ALO run (killed mid-job) lost 311,528 of 1,869,370
rows, which at-least-once must not do (D58). The recorded run has `tx.late` = 0 and `late_legs` = 0,
so late events do not explain it. This fills the same input once (replay of the restart test's
range), then runs the BOUNDED job in ALO mode with NO kill and counts the output's distinct tx_ids:

  * rows missing without a kill  -> the loss is in the ALO sink/job path, not in recovery;
  * nothing missing without a kill -> the loss needs the kill (recovery in ALO, or how the harness
    reads a killed run's topic).

Either way the topic is read directly (--keep keeps scratch topics and Parquet for inspection).
Writes results/M04/<ds>/d58_probe.json. It does not touch restart.json.
"""

from __future__ import annotations

import argparse
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common
    from eval import m04_parity as P
    from eval.m04_exactly_once import exactly_once_report
    from ops import bounded_run, flink_job, scratch
    from stream.replayer.replayer import parse_range
    from stream.settings import BROKERS
    from tests.parity.run_restart import DAYS, ids_in

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--ckpt", default="5s")
    p.add_argument("--timeout", type=float, default=3600.0)
    p.add_argument("--keep", action="store_true")
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    common.require_data_root()
    if common.git_dirty() and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    if flink_job.feature_jobs(states=flink_job.LIVE_STATES):
        p.error("a feature job is live on the cluster: make flink-stop")
    names = (common.ROOT / "features" / "feature_names_v1.txt").read_text().split()
    frm_ms, to_ms = parse_range(*DAYS)
    lo, hi, n_rows = P.spark_id_range(args.ds, frm_ms, to_ms)
    prefix = f"d58{int(time.time())}."
    work = common.ROOT / "var" / "m04_d58" / prefix.rstrip(".")
    created = list(scratch.input_topics(prefix))
    scratch.create_topics(scratch.input_topics(prefix), BROKERS)
    doc: dict = {"dataset": args.ds, "range": {"days": list(DAYS), "rows": n_rows}}
    try:
        doc["ingest"] = scratch.ingest_range(prefix, *DAYS, "asap", work / "ingest")
        for mode in ("alo", "eos"):  # EOS is the control on the same input and the same code path
            out_prefix = f"{prefix}{mode}."
            created += list(scratch.output_topics(out_prefix))
            run = bounded_run.run_bounded(
                label=mode, prefix=prefix, out_prefix=out_prefix, mode=mode,
                checkpoint=args.ckpt, idleness_ms=0, ooo_ms=None, parallelism=None,
                n_features=len(names), out_dir=work / mode, brokers=BROKERS,
                timeout_s=args.timeout,
            )  # fmt: skip
            if run["job_state"] == "FINISHED":
                run["exactly_once"] = exactly_once_report(range(lo, hi), ids_in(work / mode))
            doc[f"{mode}_no_kill"] = run
        a, e = doc["alo_no_kill"].get("exactly_once"), doc["eos_no_kill"].get("exactly_once")
        doc["finding"] = {
            "alo_missing_without_kill": a and a["missing"],
            "alo_duplicates_without_kill": a and a["duplicates"],
            "eos_missing_without_kill": e and e["missing"],
            "loss_needs_the_kill": None if a is None else a["missing"] == 0,
        }
    finally:
        if not args.keep:
            scratch.delete_topics(created, BROKERS)
            shutil.rmtree(work, ignore_errors=True)
    doc.update(common.provenance())
    out = common.ROOT / "results" / "M04" / args.ds / "d58_probe.json"
    common.write_json(out, doc)
    print(f"wrote {out}: {doc.get('finding')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
