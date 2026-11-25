"""M05 T5: end-to-end latency per Flink mode, checkpoint interval and offered rate (D59, D20).

    uv run python -m eval.m05_latency_matrix --ds hi_small [--cells eos-5s-0.9x,alo-5s-0.9x,...]

The manual's columns are fixed replay speeds (1440x, 10,000x, ASAP). On this laptop the local Flink
job sustains `S` messages/s (`results/M04/<ds>/local_bench.json`), far below what those speeds
offer, so their cells would measure queue depth. The columns here are therefore fractions of the
MEASURED sustained rate S (0.9x: the job keeps up; 3x: deliberately over-driven, labelled
saturated). The manual's three columns are listed in the output with their offered rate as a
multiple of S and are NOT RUN (full-speed belongs to the M09 EKS run).

Each cell: its own topics and database; a COLD Flink state (no warm-up) unless the cell says
`warmed`; the first `rate x seconds` messages of replay day 1 at `rate` msgs/s; then a drain.
Cold-start alert counts are not comparable with real volume (the first 24 h are the training
burn-in, D04); the latency is what the cell measures.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

MANUAL_SPEEDS = {"1440x": 1440, "10000x": 10000, "asap": None}
SAT_SECONDS = 120  # the saturated cell is shorter: its backlog grows and drains slowly
NOT_RUN = "not measured (time-boxed; laptop-bound; full-speed belongs to the M09 EKS run)"
DEFAULT_CELLS = "eos-1s-0.9x,eos-5s-0.9x,eos-10s-0.9x,alo-5s-0.9x,eos-5s-0.9x-p1,eos-5s-0.9x-warm"
WARM_DAYS = ("2022-09-01", "2022-09-04")  # 72 h of event time before the measured day
WARM_MEASURED_DAY = ("2022-09-04", "2022-09-05")


def parse_cell(label: str, sustained: float, seconds: int) -> dict[str, Any]:
    """`eos-5s-0.9x[-warm][-p1]` -> the cell's parameters; the rate is the factor times S.

    `-p1` runs the Flink job with parallelism 1: the way to saturate it, because the generator
    (replayer + connectors) tops out near 3,400 msgs/s here (local_bench.json, rung 6000), below
    what a parallelism-4 job absorbs.
    """
    parts = label.split("-")
    parallelism = None
    if parts[-1].startswith("p") and parts[-1][1:].isdigit():
        parallelism = int(parts.pop()[1:])
    warm = parts[-1] == "warm"
    if warm:
        parts = parts[:-1]
    mode, ckpt, factor = parts
    if mode not in ("eos", "alo") or not ckpt.endswith("s") or not factor.endswith("x"):
        raise ValueError(f"bad cell {label!r}: use <eos|alo>-<N>s-<factor>x[-warm]")
    mult = float(factor[:-1])
    rate = int(round(sustained * mult))
    return {
        "label": label, "mode": mode, "ckpt": ckpt, "factor_of_sustained": mult, "rate": rate,
        "messages": rate * seconds, "warmed": warm, "parallelism": parallelism,
        "saturated_by_design": mult > 1.0 or parallelism == 1,
    }  # fmt: skip


def manual_columns(per_day_rows: int, sustained: float) -> dict[str, Any]:
    """The manual's columns, as offered rates on day 1 and multiples of the sustained rate."""
    out = {}
    for name, speed in MANUAL_SPEEDS.items():
        if speed is None:
            out[name] = {"offered_msgs_per_s": None, "multiple_of_sustained": None,
                         "status": NOT_RUN + "; unbounded rate"}  # fmt: skip
            continue
        offered = per_day_rows / 86_400 * speed
        out[name] = {
            "offered_msgs_per_s": round(offered, 1),
            "multiple_of_sustained": round(offered / sustained, 2),
            "status": NOT_RUN,
        }
    return out


def run_matrix(ds: str, labels: list[str], seconds: int) -> dict[str, Any]:
    from batch.spark import common
    from ml import registry
    from services.common import settings

    bench = json.loads((common.ROOT / "results" / "M04" / ds / "local_bench.json").read_text())
    if not bench.get("sustained"):
        raise SystemExit("local_bench.json has no sustained rate: run eval.m04_local_bench first")
    s = float(bench["sustained"]["offered"])
    import mlflow

    mlflow.set_tracking_uri(settings.MLFLOW_URI)
    version = registry.resolve_version(mlflow.MlflowClient(), ds)
    eda = json.loads((common.ROOT / "results" / "M01" / ds / "eda.json").read_text())
    day1 = int(eda["per_day"][0]["rows"])

    cells = []
    for label in labels:
        c = parse_cell(label, s, SAT_SECONDS if label.endswith("-p1") else seconds)
        print(
            f"cell {label}: {c['rate']} msgs/s x {seconds} s = {c['messages']} messages", flush=True
        )
        cells.append({**c, **run_cell(ds, c, version, seconds)})
    return {
        "dataset": ds,
        "sustained_msgs_per_s_from_local_bench": s,
        "local_bench_resolution": bench.get("resolution"),
        "seconds_per_cell": seconds,
        "model_version": version,
        "cells": cells,
        "manual_columns": manual_columns(day1, s),
        "not_run_cells": NOT_RUN,
    }


def run_cell(ds: str, c: dict[str, Any], version: str, seconds: int) -> dict[str, Any]:
    from batch.spark import common
    from eval import m05_run

    cell = m05_run.Cell(
        mode=c["mode"], ckpt=c["ckpt"], rate=c["rate"], messages=c["messages"],
        parallelism=c["parallelism"],
    )  # fmt: skip
    work = common.ROOT / "var" / "m05_latency" / c["label"]
    out: dict[str, Any] = {"d58_open": c["mode"] == "alo"}
    try:
        with m05_run.Session(cell, work, version).open() as sess:
            if c["warmed"]:
                warm_msgs = None  # the whole 72 h at the cell's rate
                out["warm_up"] = sess.replay(
                    *WARM_DAYS, f"rate:{c['rate']}", warm_msgs, "warm", sample=False
                )
                out["warm_up_drain"] = sess.drain()
                first, last = WARM_MEASURED_DAY
            else:
                first, last = "2022-09-01", "2022-09-19"
            out["replay"] = sess.replay(first, last, f"rate:{c['rate']}", c["messages"], "measured")
            out["drain"] = sess.drain()
            out["series"] = sess.series
            out["counts"] = sess.counts()
            out["flink"] = sess.flink_state()
            out["latency"] = sess.latency(
                out["replay"]["started_wall_ms"], out["replay"]["ended_wall_ms"] - 30_000
            )
            out["alerts_whole_run_including_warm_up"] = out["counts"]["alerts"]
            out["alert_tx_ids"] = sess.alert_ids(out["replay"]["started_wall_ms"])
            out["generator_kept_up"] = out["replay"]["achieved_msgs_per_s"] >= 0.95 * c["rate"]
            from eval.m04_local_bench import classify

            out["backlog"] = classify(
                [x for x in out["series"] if x["tag"] == "measured"], float(c["rate"]),
                consumed_key="flink_committed",
            )  # fmt: skip
            out["canonical_messages"] = out["drain"]["canonical"]
            out["scores_on_topic"] = out["drain"]["scores"]
            # messages on tx.scores below messages on tx.canonical: the last event-minutes still
            # held by the watermark, and (ALO after a failure) duplicates would lower it further;
            # it is a COUNT of messages, not of distinct tx_ids
            out["scores_below_canonical"] = out["drain"]["canonical"] - out["drain"]["scores"]
    except Exception as exc:  # noqa: BLE001 - the cell's failure is a result, not a crash
        out["error"] = f"{type(exc).__name__}: {exc}"[:500]
    summary = work / "alerts.json"  # written when the session stopped the service (SIGTERM)
    if summary.is_file():
        out["alerts_service_summary"] = json.loads(summary.read_text())
    out["provenance"] = common.provenance()
    out["volume_note"] = (
        "warmed with 72 h of event time" if c["warmed"] else
        "cold-start, not volume-comparable"
    )  # fmt: skip
    return out


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common
    from ops import flink_job

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--cells", default=DEFAULT_CELLS)
    p.add_argument("--seconds", type=int, default=300)
    p.add_argument("--allow-dirty", action="store_true")
    p.add_argument("--merge", action="store_true", help="replace these cells in an existing file")
    p.add_argument("--out", type=Path)
    args = p.parse_args(argv)

    common.require_data_root()
    if common.git_dirty() and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    if flink_job.feature_jobs(states=flink_job.LIVE_STATES):
        p.error("a feature job is live on the cluster: make flink-stop")
    doc = run_matrix(args.ds, args.cells.split(","), args.seconds)
    out = args.out or common.ROOT / "results" / "M05" / args.ds / "latency_matrix.json"
    if args.merge and out.is_file():
        old = json.loads(out.read_text())
        new = {c["label"]: c for c in doc["cells"]}
        cells = [new.pop(c["label"], c) for c in old["cells"]] + list(new.values())
        doc = {**old, "cells": cells}
        doc["merged_runs_note"] = (
            "cells were measured in more than one invocation: read each cell's own `provenance`; "
            "the commit at the top level is the LAST invocation's"
        )
    doc.update(common.provenance())
    common.write_json(out, doc)
    failed = [c["label"] for c in doc["cells"] if "error" in c]
    problems = [
        c["label"]
        for c in doc["cells"]
        if "error" not in c and not (c["drain"]["drained"] and c.get("generator_kept_up", False))
    ]
    print(
        f"wrote {out}; cells with an error: {failed}; not drained or generator behind: {problems}"
    )
    return 1 if failed or problems else 0


if __name__ == "__main__":
    sys.exit(main())
