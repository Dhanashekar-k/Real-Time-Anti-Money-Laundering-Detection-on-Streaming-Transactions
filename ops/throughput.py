"""Throughput steps (M14): replay at fixed rates, record whether tx.canonical's consumer lag grows.

    python -m ops.throughput --target kind --rates 500 --seconds 60      # the rehearsal, free
    python -m ops.throughput --target eks  --rates 3000,6000,10000       # make cloud-throughput

Each rate gets its OWN slice (a different UTC day, `from` and `to`, so no two rates replay the same
messages) of `rate x seconds` messages, paced at that rate (`pacing.mode=rate`, a total over the
banks, as in the main replay). The first rate at which the lag GROWS ends the series: the later
rates are not run (`stopped_because`). Per rate it records the offered rate, the achieved rate (the
replayer's own `messages / seconds`), the lag at the start and at the end of the replay, the
slope of the lag over the replay (messages per second) and the duration.

The lag. Primary: Flink's `pendingRecords` of `Source:_tx_canonical`, summed over its subtasks: the
records the source has not read yet, from the consumer's own position against the log end. It is NOT
the consumer group's committed lag, which the Flink job moves only at a checkpoint (every 30 s on
min12, 5 s on kind) and which therefore saw-tooths by up to `rate x checkpoint interval` (52,337 on
kind against under 1,800 for `pendingRecords` in the same replay). The group lag is recorded too,
under `committed_group_lag`, for reading only. Both come from Prometheus (15 s scrape): the
samples are one per scrape, the slope a least-squares line through those inside the replay window.

"Grows" is a CHOICE, recorded in the file: the slope exceeds `growth_fraction` (default 1 %) of the
offered rate and the lag at the end is above the lag at the start, i.e. the pipeline fell behind by
at least 1 message in 100 offered. A rate at which the replayer itself did not keep up (achieved
under 90 % of offered) is flagged `replayer_limited`: it says nothing about the pipeline.

Nothing here is a capacity claim beyond "at this rate, over this window, the lag was flat or
growing".
The EKS path reuses the same helpers as `make cloud-replay` and has not been run on AWS.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import sys
import time
import urllib.parse
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PROM = "http://127.0.0.1:19090"  # `ops.port_forward --target <t> --only prometheus`
START_DAY = "2022-09-07"  # the main replay uses 2022-09-05; one day per rate from here
SCRAPE_S = 15
Q_PENDING = (
    'sum(flink_taskmanager_job_task_operator_pendingRecords{operator_name="Source:_tx_canonical"})'
)
Q_GROUP = 'sum by (consumergroup)(kafka_consumergroup_lag{topic="tx.canonical"})'
REPLAYED = re.compile(r"replayed (\d+) messages .* in ([0-9.]+)s")

Points = list[tuple[float, float]]  # (epoch seconds, value)


class ThroughputError(RuntimeError):
    pass


# --- pure parts (unit-tested) -----------------------------------------------------------------


def plan_slices(rates: Sequence[int], seconds: int, start_day: str = START_DAY) -> list[dict]:
    """One slice per rate: `rate x seconds` messages from the start of its own UTC day (`to` is the
    next day, so a day that holds fewer messages ends the replay early; the file records that)."""
    day = dt.date.fromisoformat(start_day)
    out = []
    for i, rate in enumerate(rates):
        d = day + dt.timedelta(days=i)
        out.append({"rate": int(rate), "from": d.isoformat(),
                    "to": (d + dt.timedelta(days=1)).isoformat(),
                    "max_messages": int(rate) * int(seconds)})  # fmt: skip
    return out


def parse_replayed(log: str) -> tuple[int, float]:
    """(messages, seconds) from the replayer's last line (`replayed N messages (...) in S s`)."""
    found = REPLAYED.findall(log)
    if not found:
        raise ThroughputError("the replayer log has no 'replayed N messages ... in S s' line")
    n, s = found[-1]
    return int(n), float(s)


def slope_per_second(points: Points) -> float | None:
    """Least-squares slope (value per second); None with fewer than 3 points or no time spread."""
    if len(points) < 3:
        return None
    n = len(points)
    mt = sum(t for t, _ in points) / n
    mv = sum(v for _, v in points) / n
    var = sum((t - mt) ** 2 for t, _ in points)
    if var == 0:
        return None
    return sum((t - mt) * (v - mv) for t, v in points) / var


def inside(points: Points, lo: float, hi: float) -> Points:
    return [(t, v) for t, v in points if lo <= t <= hi]


def judge(
    *, offered: float, achieved: float, lag: Points, lo: float, hi: float, growth_fraction: float
) -> dict[str, Any]:
    """The verdict for one rate from its lag samples and the replay window [lo, hi]."""
    win = inside(lag, lo, hi)
    before = [p for p in lag if p[0] <= lo]
    start = before[-1][1] if before else (win[0][1] if win else None)
    end = win[-1][1] if win else None
    slope = slope_per_second(win)
    enough = slope is not None and start is not None and end is not None
    grows = bool(enough and slope > growth_fraction * offered and end > start)
    return {
        "lag_start": start,
        "lag_end": end,
        "lag_slope_per_s": None if slope is None else round(slope, 2),
        "lag_samples_in_window": len(win),
        "lag_grows": grows if enough else None,
        "replayer_limited": achieved < 0.9 * offered,
        "growth_rule": f"slope > {growth_fraction:g} x offered rate and lag_end > lag_start",
        "judged": bool(enough),
    }


# --- the clusters -----------------------------------------------------------------------------


class Cluster:
    """What a rate needs from a cluster; two implementations below."""

    name = "?"

    def install_replay(self, run_id: str, sets: Sequence[str]) -> str:  # returns the Job's name
        raise NotImplementedError

    def wait_job(self, job: str, timeout_s: int) -> None:
        raise NotImplementedError

    def job_info(self, job: str) -> dict[str, Any]:  # {"start": epoch, "end": epoch}
        raise NotImplementedError

    def job_log(self, job: str) -> str:
        raise NotImplementedError


def _epoch(stamp: str) -> float:
    return dt.datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()


def _job_info(doc: Mapping[str, Any]) -> dict[str, Any]:
    st = doc["status"]
    return {"start": _epoch(st["startTime"]), "end": _epoch(st["completionTime"])}


class Kind(Cluster):
    name = "kind"

    def __init__(self) -> None:
        from ops import kind_rehearsal as kr

        self.kr = kr

    def install_replay(self, run_id: str, sets: Sequence[str]) -> str:
        import os

        from ops import cloud_scale as cs

        kr = self.kr
        kr.guard_cluster()
        releases = cs.load_releases(profile=kr.PROFILE, stage="replay")
        pw = os.environ.get("AML_PG_PASSWORD", "postgres")
        base = kr.replay_sets(warehouse=kr.DATA_ROOT / "warehouse", pg_password=pw)
        cs.install_releases(
            releases, sha=kr._image_tag(), registry="", kubeconfig=kr.KUBECONFIG,
            profile=kr.PROFILE, outputs=None, run_id=run_id, extra_set=[*base, *sets],
            helm_flags=kr.HELM_FLAGS,
        )  # fmt: skip
        return f"replay-{run_id.lower()}-all"

    def wait_job(self, job: str, timeout_s: int) -> None:
        self.kr.kubectl("wait", "--for=condition=complete", f"job/{job}", "-n", "aml",
                        "--timeout", f"{timeout_s}s")  # fmt: skip

    def job_info(self, job: str) -> dict[str, Any]:
        out = self.kr.kubectl("-n", "aml", "get", "job", job, "-o", "json",
                              capture_output=True, text=True)  # fmt: skip
        return _job_info(json.loads(self.kr._text(out)))

    def job_log(self, job: str) -> str:
        out = self.kr.kubectl("-n", "aml", "logs", f"job/{job}", capture_output=True, text=True)
        return self.kr._text(out)


class Eks(Cluster):
    """The same calls `make cloud-replay` makes (ops.cloud_scale.replay), one Job per rate. NOT RUN
    on AWS yet: it is the only part of this file no test or rehearsal has exercised."""

    name = "eks"

    def __init__(self) -> None:
        from ops import cloud_scale as cs

        self.cs = cs
        self.out = cs._tf_outputs()
        self.profile = self.out["node_profile"]
        if self.profile == "none":
            raise ThroughputError("the cluster has node_profile=none: nothing to replay on")
        self.kubeconfig = cs._kubeconfig(self.out["cluster_name"])

    def _k(self, *args: str) -> str:
        import subprocess

        done = subprocess.run(["kubectl", "--kubeconfig", str(self.kubeconfig), *args],
                              cwd=ROOT, capture_output=True, text=True, check=True)  # fmt: skip
        return done.stdout

    def install_replay(self, run_id: str, sets: Sequence[str]) -> str:
        cs = self.cs
        releases = cs.load_releases(profile=self.profile, stage="replay")
        if cs.wait_apps_ready(self.kubeconfig) != 0:
            raise ThroughputError("the apps are not ready")
        cs.install_releases(
            releases, sha=cs._git_head(), registry=cs._registry(self.out["ecr_repositories"]),
            kubeconfig=self.kubeconfig, profile=self.profile, outputs=self.out, run_id=run_id,
            extra_set=list(sets),
        )  # fmt: skip
        return f"replay-{run_id.lower()}-all"

    def wait_job(self, job: str, timeout_s: int) -> None:
        self._k("wait", "--for=condition=complete", f"job/{job}", "-n", "aml",
                "--timeout", f"{timeout_s}s")  # fmt: skip

    def job_info(self, job: str) -> dict[str, Any]:
        return _job_info(json.loads(self._k("-n", "aml", "get", "job", job, "-o", "json")))

    def job_log(self, job: str) -> str:
        return self._k("-n", "aml", "logs", f"job/{job}")


# --- Prometheus -------------------------------------------------------------------------------


def prom_range_by(query: str, lo: float, hi: float, step: int = SCRAPE_S) -> dict[str, Points]:
    """{`consumergroup` label (or "") -> points} of a range query."""
    url = f"{PROM}/api/v1/query_range?" + urllib.parse.urlencode(
        {"query": query, "start": lo, "end": hi, "step": step}
    )
    with urllib.request.urlopen(url, timeout=30) as resp:  # noqa: S310 - loopback only
        got = json.loads(resp.read())
    if got["status"] != "success":
        raise ThroughputError(f"prometheus: {got}")
    return {
        r["metric"].get("consumergroup", ""): [(float(t), float(v)) for t, v in r["values"]]
        for r in got["data"]["result"]
    }


def prom_range(query: str, lo: float, hi: float, step: int = SCRAPE_S) -> Points:
    """The single series of an aggregate query ([] when it has none)."""
    got = prom_range_by(query, lo, hi, step)
    return next(iter(got.values()), [])


def prom_ready() -> bool:
    try:
        with urllib.request.urlopen(PROM + "/-/ready", timeout=5) as resp:  # noqa: S310
            return resp.status == 200
    except OSError:
        return False


# --- the run ----------------------------------------------------------------------------------


def run_rate(cluster: Cluster, slice_: Mapping[str, Any], *, growth_fraction: float, settle_s: int,
             sleep: Callable[[float], None] | None = None) -> dict[str, Any]:  # fmt: skip
    rate = slice_["rate"]
    run_id = "t" + time.strftime("%m%d%H%M%S", time.gmtime())
    sets = [
        "combined=true", "pacing.mode=rate", f"pacing.value={rate}", f"from={slice_['from']}",
        f"to={slice_['to']}", f"maxMessages={slice_['max_messages']}",
    ]  # fmt: skip
    job = cluster.install_replay(run_id, sets)
    cluster.wait_job(job, timeout_s=max(600, 3 * slice_["max_messages"] // max(rate, 1)))
    info = cluster.job_info(job)
    messages, seconds = parse_replayed(cluster.job_log(job))
    achieved = messages / seconds if seconds else 0.0
    (sleep or time.sleep)(
        settle_s + SCRAPE_S
    )  # the last scrapes after the replay, and the catch-up
    lo, hi = info["start"], info["end"]
    pad = 2 * SCRAPE_S
    pending = prom_range(Q_PENDING, lo - pad, hi + settle_s + SCRAPE_S)
    groups = prom_range_by(Q_GROUP, lo - pad, hi + settle_s + SCRAPE_S)
    verdict = judge(offered=rate, achieved=achieved, lag=pending, lo=lo, hi=hi,
                    growth_fraction=growth_fraction)  # fmt: skip
    after = [v for t, v in pending if t >= hi + settle_s]
    return {
        "offered_rate": rate,
        "achieved_rate": round(achieved, 1),
        "messages": messages,
        "planned_messages": slice_["max_messages"],
        "replayer_seconds": seconds,
        "job_seconds": round(hi - lo, 1),
        "slice": {"from": slice_["from"], "to": slice_["to"]},
        "run_id": run_id,
        "job": job,
        **verdict,
        "lag_after_settle": after[0] if after else None,
        "settle_s": settle_s,
        "lag_samples": [[round(t - lo, 1), v] for t, v in pending],
        "committed_group_lag": {
            "note": "the consumer groups' committed lag on tx.canonical: it moves at Flink's "
            "checkpoints (saw-tooth) and a group of an EARLIER Flink run keeps its last offsets, "
            "so its lag stays; recorded per group for reading, not used for the verdict",
            "by_group": {
                g: {
                    "max_in_window": max((v for _, v in inside(pts, lo, hi)), default=None),
                    "samples": [[round(t - lo, 1), v] for t, v in pts],
                }
                for g, pts in groups.items()
            },
        },
    }


def run(cluster: Cluster, rates: Sequence[int], *, seconds: int, growth_fraction: float,
        settle_s: int, budget_minutes: float) -> dict[str, Any]:  # fmt: skip
    started = time.monotonic()
    done: list[dict[str, Any]] = []
    stopped = "all the rates ran"
    for sl in plan_slices(rates, seconds):
        used = (time.monotonic() - started) / 60
        need = (seconds + settle_s + 120) / 60  # the replay, the settle and the Job's start-up
        if done and used + need > budget_minutes:
            stopped = f"time budget: {used:.1f} of {budget_minutes:g} min used, {need:.1f} needed"
            break
        res = run_rate(cluster, sl, growth_fraction=growth_fraction, settle_s=settle_s)
        done.append(res)
        if res["lag_grows"]:
            stopped = f"the lag grew at {sl['rate']} msg/s"
            break
    return {
        "cluster": cluster.name,
        "rates_asked": list(rates),
        "rates_run": [r["offered_rate"] for r in done],
        "stopped_because": stopped,
        "seconds_per_rate": seconds,
        "growth_fraction": growth_fraction,
        "results": done,
        "elapsed_minutes": round((time.monotonic() - started) / 60, 1),
    }


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--target", required=True, choices=["kind", "eks"])
    p.add_argument("--rates", default="3000,6000,10000")
    p.add_argument("--seconds", type=int, default=90, help="messages per rate = rate x seconds")
    p.add_argument("--growth-fraction", type=float, default=0.01)
    p.add_argument("--settle", type=int, default=45, help="seconds to watch the catch-up")
    p.add_argument("--budget-minutes", type=float, default=30.0)
    args = p.parse_args(argv)
    rates = [int(r) for r in args.rates.split(",")]
    if not prom_ready():
        print(f"NOT RUN: Prometheus does not answer on {PROM}: start `python -m ops.port_forward "
              f"--target {args.target} --only prometheus`", file=sys.stderr)  # fmt: skip
        return 1
    try:
        cluster: Cluster = Kind() if args.target == "kind" else Eks()
        doc = run(cluster, rates, seconds=args.seconds, growth_fraction=args.growth_fraction,
                  settle_s=args.settle, budget_minutes=args.budget_minutes)  # fmt: skip
    except (ThroughputError, OSError) as exc:
        print(f"NOT DONE: {exc}", file=sys.stderr)
        return 1
    from batch.spark import common

    doc.update(common.provenance())
    doc["what"] = "tx.canonical consumer lag at fixed replay rates; " + (
        "a local kind REHEARSAL, not an EKS measurement" if args.target == "kind" else "EKS"
    )
    out = ROOT / "results" / "M14" / ("eks_throughput.json" if args.target == "eks"
                                      else "kind_throughput.json")  # fmt: skip
    out.write_text(json.dumps(doc, indent=2, sort_keys=True, default=str) + "\n")
    print(json.dumps({k: v for k, v in doc.items() if k != "results"}, indent=2, default=str))
    for r in doc["results"]:
        print({k: r[k] for k in ("offered_rate", "achieved_rate", "lag_start", "lag_end",
                                 "lag_slope_per_s", "lag_grows", "replayer_limited",
                                 "job_seconds")})  # fmt: skip
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
