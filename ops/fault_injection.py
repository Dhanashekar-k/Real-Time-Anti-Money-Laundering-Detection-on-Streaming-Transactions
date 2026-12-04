"""Fault injection during a replay of a fixed 2-day slice (M08 step 3).

    uv run python -m ops.fault_injection --run 1 --duration 300 --faults 4 --seed 1
    uv run python -m ops.fault_injection --run 1 --seed 1 --plan-only   # print the plan only

`make chaos RUNS=20` calls this once per run. A run builds its own topics (prefix `m8r<i>.`) and
database, replays 2022-09-05..07 at `--speedup` (default 600x: about 288 s), injects the faults
below at random (seeded) times, then drains Flink, waits for every consumer group to reach its
end and compares with the cached golden run (`make golden-run`). It writes
`results/M08/run_<i>/faults.json` (the timeline) and `reconcile.json`. The model version is
pinned by number: hot swap is off.

Faults (the manual's list; the scorer, the alert service and the connectors are HOST processes in
this repository, not compose services, so "docker kill" is a SIGKILL of the pid and the
injector plays the orchestrator and starts the process again after a few seconds):

    flink_tm_kill     docker kill the TaskManager; compose may restart it, else the injector does
    redpanda_restart  docker restart the single broker: a full outage; clients must retry
    scorer_kill       SIGKILL, restart after `downtime_s`
    alerts_kill       SIGKILL, restart after `downtime_s`
    connector_kill    SIGKILL one connector (bank A or B), restart after `downtime_s`

The window: `--duration` is the time over which faults may fall (default 300 s). A slice replayed at
the replay's length is 172,800 s of event time / speedup if the pipeline keeps up (600x: 288 s;
20000x: 8.6 s, then the pipeline sets the pace, not the clock). When the cached golden run's replay
took less than `--duration`, the window shrinks to 90 % of that: every fault must land DURING the
replay or the run says so (`faults_during_replay`).
"""

from __future__ import annotations

import argparse
import json
import random
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from ops import chaos_session, flink_job, reconcile

ROOT = chaos_session.ROOT

KINDS = ("flink_tm_kill", "redpanda_restart", "scorer_kill", "alerts_kill", "connector_kill")
PROCESS_KINDS = {"scorer_kill": "scorer", "alerts_kill": "alerts"}
MARGIN_S = 10.0  # no fault in the first and the last seconds of the window
MIN_GAP_S = 20.0  # a fault is given time to be recovered from before the next one
DOWNTIME_RANGE_S = (
    2.0,
    6.0,
)  # how long a killed host process stays down (the orchestrator's delay)


@dataclass(frozen=True)
class Fault:
    at_s: float  # seconds after the replay started
    kind: str
    target: str  # a container, a process name, or a bank
    downtime_s: float | None  # for host processes: how long it stays down


def plan_faults(
    seed: int,
    n: int,
    window_s: float,
    *,
    margin_s: float = MARGIN_S,
    min_gap_s: float = MIN_GAP_S,
    kinds: Sequence[str] = KINDS,
) -> list[Fault]:
    """`n` faults at random times in [margin, window - margin], at least `min_gap_s` apart.

    Pure: the same arguments give the same plan. Kinds are drawn without repeating until every kind
    has been used (n <= 5 gives n different kinds), then shuffled again. Times: n uniform draws over
    the span left after reserving the gaps, sorted, then pushed apart by i * gap.
    """
    if n < 0:
        raise ValueError("n must be >= 0")
    span = window_s - 2 * margin_s - (n - 1) * min_gap_s if n else 0.0
    if n and span <= 0:
        raise ValueError(
            f"a {window_s:.0f} s window cannot hold {n} faults {min_gap_s:.0f} s apart with "
            f"{margin_s:.0f} s margins: lower --faults or raise --duration"
        )
    rng = random.Random(seed)
    order: list[str] = []
    while len(order) < n:
        deck = list(kinds)
        rng.shuffle(deck)
        order.extend(deck)
    times = sorted(rng.uniform(0, span) for _ in range(n))
    plan = []
    for i, (t, kind) in enumerate(zip(times, order[:n], strict=True)):
        at = round(margin_s + t + i * min_gap_s, 1)
        if kind == "connector_kill":
            target = f"connector_{rng.choice('AB')}"
        elif kind in PROCESS_KINDS:
            target = PROCESS_KINDS[kind]
        else:
            target = chaos_session.CONTAINERS["flink_tm" if kind == "flink_tm_kill" else "redpanda"]
        downtime = (
            None
            if kind in ("flink_tm_kill", "redpanda_restart")
            else round(rng.uniform(*DOWNTIME_RANGE_S), 1)
        )
        plan.append(Fault(at, kind, target, downtime))
    return plan


def window_for(duration_s: float, golden_replay_s: float | None) -> float:
    """The span faults may fall in: `--duration`, or 90 % of the golden replay if shorter."""
    if golden_replay_s is None:
        return duration_s
    return min(duration_s, 0.9 * golden_replay_s)


Docker = Callable[[list[str]], str]


def _docker(cmd: list[str]) -> str:
    r = subprocess.run(["docker", *cmd], capture_output=True, text=True, timeout=300, check=False)
    if r.returncode != 0:
        raise RuntimeError(f"docker {' '.join(cmd)}: {r.stderr.strip()}")
    return r.stdout


def _container_running(name: str, docker: Docker) -> bool:
    return docker(["inspect", "-f", "{{.State.Running}}", name]).strip() == "true"


class Injector:
    """Runs a plan on a thread, beside the replay. `finish()` joins it and returns the timeline."""

    def __init__(
        self,
        session: Any,
        plan: Sequence[Fault],
        *,
        docker: Docker = _docker,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.session, self.plan, self.docker, self.clock, self.sleep = (
            session, plan, docker, clock, sleep,
        )  # fmt: skip
        self.events: list[dict[str, Any]] = []
        self.t0 = clock()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._error: BaseException | None = None

    def start(self) -> Injector:
        self._thread.start()
        return self

    def _run(self) -> None:
        try:
            for fault in self.plan:
                wait = fault.at_s - (self.clock() - self.t0)
                if wait > 0:
                    self.sleep(wait)
                replay_running = (
                    self.session.replayer is not None and self.session.replayer.poll() is None
                )
                event: dict[str, Any] = {
                    **asdict(fault),
                    "fired_at_s": round(self.clock() - self.t0, 2),
                    "fired_at_wall_ms": int(time.time() * 1000),
                    "during_replay": replay_running,
                }
                try:
                    event.update(self.inject(fault))
                    event["ok"] = True
                except Exception as exc:  # noqa: BLE001 - recorded: a fault that failed is a result
                    event.update(ok=False, error=f"{type(exc).__name__}: {exc}")
                event["recovered_at_s"] = round(self.clock() - self.t0, 2)
                self.events.append(event)
        except BaseException as exc:  # noqa: BLE001
            self._error = exc

    def inject(self, fault: Fault) -> dict[str, Any]:
        if fault.kind in ("scorer_kill", "alerts_kill", "connector_kill"):
            pid = self.session.kill(fault.target)
            self.sleep(fault.downtime_s or 0.0)
            self.session.spawn(fault.target)
            return {"pid_killed": pid, "restarted_by": "injector"}
        if fault.kind == "redpanda_restart":
            started = self.clock()
            self.docker(["restart", fault.target])
            return {"restart_seconds": round(self.clock() - started, 1), "restarted_by": "docker"}
        if fault.kind == "flink_tm_kill":
            known = flink_job.taskmanager_ids()
            self.docker(["kill", fault.target])
            self.sleep(
                8.0
            )  # does compose bring it back? (`on-failure:5` after a SIGKILL: unconfirmed)
            by = "compose"
            if not _container_running(fault.target, self.docker):
                by = "injector"
                self.docker(["start", fault.target])
            back = flink_job.wait_new_taskmanager(known, 180.0)
            return {
                "restarted_by": by,
                "new_taskmanager_after_s": None if back is None else round(back + 8.0, 1),
            }
        raise ValueError(f"unknown fault kind {fault.kind!r}")

    def finish(self) -> dict[str, Any]:
        self._thread.join()
        if self._error:
            raise self._error
        return {"events": self.events}


def run_chaos(
    run: int,
    duration_s: float,
    n_faults: int,
    seed: int,
    *,
    version: str | None = None,
    results: Path | None = None,
    speedup: int = chaos_session.SPEEDUP,
) -> dict[str, Any]:
    """One chaos run end to end; writes faults.json and reconcile.json; returns reconcile.json."""
    from batch.spark import common

    results = results or reconcile.RESULTS
    run_dir = results / f"run_{run}"
    version = version or chaos_session.pinned_model_version()
    expected, golden_meta = reconcile.read_expected()  # FileNotFoundError: run make golden-run
    chaos_session.check_golden_matches(golden_meta, version, speedup, chaos_session.SLICE)
    window = window_for(duration_s, golden_meta["replay"]["wall_seconds"])
    plan = plan_faults(seed, n_faults, window)
    config = {
        "run": run, "seed": seed, "duration_s": duration_s, "window_s": window, "faults": n_faults,
        "slice": list(chaos_session.SLICE), "speedup": speedup,
        "model_version": version, "hot_swap": False,
        "flink_idleness_ms": chaos_session.IDLENESS_MS,
    }  # fmt: skip
    started = common.provenance()
    holder: dict[str, Injector] = {}

    def inject(session: Any) -> Injector:
        holder["i"] = Injector(session, plan).start()
        return holder["i"]

    invalid: str | None = None
    result: dict[str, Any] = {}
    try:
        result = chaos_session.run_once(
            f"r{run}", ROOT / "var" / "chaos" / f"run_{run}", version, inject, speedup=speedup
        )
    except chaos_session.RunInvalid as exc:
        invalid = str(exc)
    events = holder["i"].events if "i" in holder else []
    _write_json(
        run_dir / "faults.json",
        {
            **started,
            "config": config,
            "plan": [asdict(f) for f in plan],
            "events": events,
            "faults_fired": len(events),
            "faults_during_replay": sum(1 for e in events if e.get("during_replay")),
            "faults_failed": [e for e in events if not e.get("ok")],
        },
    )
    doc: dict[str, Any] = {
        **started, "run": run, "config": config, "invalid": invalid,
        "faults_fired": len(events),
        "golden": {k: golden_meta.get(k) for k in ("git_sha", "timestamp", "n_alerts", "n_scores")},
    }  # fmt: skip
    if result:
        actual = result["actual"]
        doc["saved_actual"] = reconcile.save_actual(actual, ROOT / "var" / "chaos" / f"run_{run}")
        doc.update(replay=result["replay"], drain=result["drain"], evidence=result["evidence"])
        try:
            report = reconcile.compare(expected, actual)
        except NotImplementedError as exc:
            doc.update(report=None, verdict={"passed": None}, compare=f"not written yet: {exc}")
        else:
            doc.update(
                report=reconcile.report_dict(report),
                verdict=reconcile.verdict(report),
                compare="ops/reconcile.py:compare",
            )
    reconcile.write_run(run_dir, doc)
    return doc


def _write_json(path: Path, doc: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=2, default=str) + "\n")


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--run", type=int, required=True, help="run number i (results/M08/run_<i>/)")
    p.add_argument("--duration", type=float, default=300.0, help="seconds faults may fall in")
    p.add_argument("--faults", type=int, default=4)
    p.add_argument(
        "--speedup",
        type=int,
        default=chaos_session.SPEEDUP,
        help="replay speedup (must match the golden run)",
    )
    p.add_argument("--seed", type=int, help="default: the run number")
    p.add_argument("--model-version", help="default: meta.model_version of the thresholds file")
    p.add_argument("--plan-only", action="store_true", help="print the plan and exit")
    args = p.parse_args(argv)
    seed = args.run if args.seed is None else args.seed
    if args.plan_only:
        for f in plan_faults(seed, args.faults, args.duration):
            print(json.dumps(asdict(f)))
        return 0
    from batch.spark import common

    common.require_data_root()
    problems = chaos_session.preflight()
    if problems:
        print("\n".join(problems), file=sys.stderr)
        return 2
    doc = run_chaos(
        args.run, args.duration, args.faults, seed, version=args.model_version, speedup=args.speedup
    )
    print(json.dumps({"run": args.run, "verdict": doc.get("verdict"), "invalid": doc["invalid"]}))
    # 1 unless the run is valid AND compare() said it passed (an unwritten compare is not a pass)
    return 0 if not doc["invalid"] and (doc.get("verdict") or {}).get("passed") is True else 1


if __name__ == "__main__":
    sys.exit(main())
