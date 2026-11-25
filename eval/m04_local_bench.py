"""M04 `local_bench.json`: the highest rate the local Flink job holds with a flat backlog.

    uv run python -m eval.m04_local_bench --ds hi_small [--rates 1000,1500,2000,3000,4000,6000]

For each offered rate: fresh scratch topics; an UNBOUNDED job (EOS, 5 s checkpoints, idleness at the
real-time default of D18) is deployed; both connectors and the replayer then feed `tx.canonical` at
`--rate R` messages per second for `--seconds`; every 5 s the harness records the messages on
`tx.canonical` and the records the Kafka source has emitted. The backlog is their difference. A rate
is SUSTAINED if the backlog does not grow over the second half of the run (slope under 1% of the
offered rate per second). The sustained rate of the machine is the highest flat rung before the
first rung that is not flat. Resolution is the ladder's step, not finer.

This is a property of THIS laptop with THIS stack running (Docker, Redpanda, two host connectors and
the replayer share the cores). It is the number the M05 latency matrix is scaled by (D59).
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

MIN_POINTS = 8
FLAT_TOLERANCE = 0.01  # backlog growth per second, as a share of the offered rate
KEPT_UP_TOLERANCE = 0.05  # the generator must reach 95% of the offered rate or the rung is invalid


def _ols_slope(xs: list[float], ys: list[float]) -> float:
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    den = sum((x - mx) ** 2 for x in xs)
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys, strict=True)) / den


def classify(
    samples: list[dict[str, Any]], offered: float, consumed_key: str = "source"
) -> dict[str, Any]:
    """Is the backlog flat over the second half of the samples? `flat` None = cannot be said.

    The backlog is `canonical - samples[consumed_key]`. Samples before the first readable value are
    dropped (a job that has not read anything reports nothing); an unreadable value AFTER the first
    readable one makes the rung undecided: a missing number is never read as 0.
    """
    out: dict[str, Any] = {"offered": offered, "n_samples": len(samples), "flat": None}
    first = next((i for i, s in enumerate(samples) if s.get(consumed_key) is not None), None)
    if first is None:
        out["why_undecided"] = f"the {consumed_key} counter was never readable"
        return out
    samples = samples[first:]
    if any(s.get(consumed_key) is None for s in samples):
        out["why_undecided"] = f"the {consumed_key} counter became unreadable during the run"
        return out
    samples = [{**s, "source": s[consumed_key], "t": s["t"] - samples[0]["t"]} for s in samples]
    if len(samples) < MIN_POINTS:
        out["why_undecided"] = f"fewer than {MIN_POINTS} samples"
        return out
    t_end = samples[-1]["t"]
    half = [s for s in samples if s["t"] >= t_end / 2]
    if len(half) < 4:
        out["why_undecided"] = "fewer than 4 samples in the second half"
        return out
    dt = half[-1]["t"] - half[0]["t"]
    produced = (half[-1]["canonical"] - half[0]["canonical"]) / dt
    consumed = (half[-1]["source"] - half[0]["source"]) / dt
    lag = [s["canonical"] - s["source"] for s in half]
    slope = _ols_slope([s["t"] for s in half], [float(v) for v in lag])
    out.update(
        produced_msgs_per_s_second_half=round(produced, 1),
        source_msgs_per_s_second_half=round(consumed, 1),
        lag_end=lag[-1],
        lag_max=max(s["canonical"] - s["source"] for s in samples),
        lag_slope_msgs_per_s2=round(slope, 3),
        generator_kept_up=produced >= offered * (1 - KEPT_UP_TOLERANCE),
    )
    if not out["generator_kept_up"]:
        out["why_undecided"] = "the replayer and connectors did not reach the offered rate"
        return out
    out["flat"] = slope <= FLAT_TOLERANCE * offered
    return out


def sustained(rungs: list[dict[str, Any]]) -> dict[str, Any] | None:
    """The highest flat rung before the first one that is not flat (an undecided one stops it)."""
    best = None
    for r in rungs:
        if r["flat"] is True:
            best = r
        else:
            break
    return best


def run_rung(ds: str, offered: int, seconds: int, brokers: str, work: Path) -> dict[str, Any]:
    from ops import flink_job, realtime, scratch

    prefix = f"lb{int(time.time())}."
    topics = {**scratch.input_topics(prefix), **scratch.output_topics(prefix)}
    scratch.create_topics(topics, brokers)
    procs: list = []
    job_id = None
    rec: dict[str, Any] = {"offered": offered, "prefix": prefix}
    try:
        args = flink_job.build_job_args(
            mode="eos",
            checkpoint_ms=5000,
            run_id=prefix.replace(".", "-") + "bench",
            topic_prefix=prefix,
            output_prefix=prefix,
        )
        job_id = flink_job.deploy(args)
        rec["job_id"] = job_id
        group = f"{prefix}aml-features-{prefix.replace('.', '-')}bench"
        deadline = time.monotonic() + 120
        while realtime.job_state(job_id) != "RUNNING":
            if time.monotonic() > deadline:
                raise TimeoutError("the job did not reach RUNNING in 120 s")
            time.sleep(1)
        conns = realtime.start_connectors(prefix, work / "connectors")
        procs += list(conns.values())
        rep = realtime.start_replayer(
            prefix, "2022-09-01", "2022-09-02", f"rate:{offered}", work / "replay"
        )
        procs.append(rep)
        t0 = time.monotonic()
        samples = []
        while time.monotonic() - t0 < seconds:
            if realtime.job_state(job_id) != "RUNNING":
                rec["job_state_at_end"] = realtime.job_state(job_id)
                break
            samples.append(realtime.sample_row(job_id, prefix, brokers, t0, group=group))
            time.sleep(max(0.0, 5 - (time.monotonic() - t0) % 5))
        rec["series"] = samples
        rec["checkpoints"] = flink_job.checkpoint_counts(job_id)
        rec.update(classify(samples, float(offered), consumed_key="committed"))
        rec["job_state_at_end"] = rec.get("job_state_at_end", realtime.job_state(job_id))
        if rec["job_state_at_end"] != "RUNNING":
            rec["flat"] = None
            rec["why_undecided"] = f"the job was {rec['job_state_at_end']} during the rung"
    finally:
        realtime.stop_processes(procs)
        if job_id:
            try:
                realtime.cancel_job(job_id)
            except Exception as exc:  # noqa: BLE001 - recorded, and the next rung refuses a live job
                rec["cancel_error"] = str(exc)[:300]
        scratch.delete_topics(list(topics), brokers)
    return rec


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common
    from ops import bounded_run, flink_job
    from stream.settings import BROKERS

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ds", default="hi_small")
    parser.add_argument("--rates", default="1000,1500,2000,3000,4000,6000")
    parser.add_argument("--seconds", type=int, default=240)
    parser.add_argument("--allow-dirty", action="store_true")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)

    common.require_data_root()
    if common.git_dirty() and not args.allow_dirty:
        parser.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    if flink_job.feature_jobs(states=flink_job.LIVE_STATES):
        parser.error("a feature job is live on the cluster: make flink-stop")
    rates = [int(r) for r in args.rates.split(",")]
    work = common.ROOT / "var" / "m04_local_bench"
    rungs: list[dict[str, Any]] = []
    for r in rates:
        print(f"rung: offered {r} msgs/s for {args.seconds} s", flush=True)
        rung = run_rung(args.ds, r, args.seconds, BROKERS, work / str(r))
        rungs.append(rung)
        print(
            f"  flat={rung.get('flat')} slope={rung.get('lag_slope_msgs_per_s2')} "
            f"source={rung.get('source_msgs_per_s_second_half')} {rung.get('why_undecided', '')}",
            flush=True,
        )
        if rung.get("flat") is not True:
            break  # the ladder stops at the first rung that is not flat
    doc = {
        "dataset": args.ds,
        "what": "highest offered rate with a flat backlog; see eval/m04_local_bench.py",
        "config": {
            "mode": "eos",
            "checkpoint_ms": 5000,
            "idleness_ms": flink_job.REALTIME_IDLENESS_MS,
            "seconds_per_rung": args.seconds,
            "flat_tolerance_share_of_offered": FLAT_TOLERANCE,
            "jar_sha256": bounded_run.jar_sha256(),
            "taskmanager_memory_bytes": flink_job.taskmanager_memory(),
            "range": "2022-09-01 to 2022-09-02, cold state",
            "also_running": (
                "Docker stack, two host connectors, the replayer; no scorer or alert service"
            ),
        },
        "rungs": rungs,
        "sustained": sustained(rungs),
        "resolution": (
            "the ladder's step: the true limit lies between the last flat and first non-flat rung"
        ),
        **common.provenance(),
    }
    out = args.out or common.ROOT / "results" / "M04" / args.ds / "local_bench.json"
    common.write_json(out, doc)
    s = doc["sustained"]
    print(f"wrote {out}: sustained={s and s['offered']}")
    return 0 if s else 1


if __name__ == "__main__":
    sys.exit(main())
