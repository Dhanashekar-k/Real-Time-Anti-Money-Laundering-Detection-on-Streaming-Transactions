"""Driver for the P2-B01 runs: the prediction gate, the planned matrix, nothing executed here.

    uv run python -m ops.run_b01 --dry-run --poll-timeout 0.05 [--json]   # the matrix + predictions
    uv run python -m ops.run_b01 seal --run <id>      # hash prediction.json AFTER you wrote it
    uv run python -m ops.run_b01 --run <id> --poll-timeout 0.05

The rule (P2-E-B1, P2-E-B3): a run starts only if `results/V2/b01/<run>/prediction.json` exists
and its `prediction.json.sha256` sidecar exists, matches the file, and is OLDER than the run start.
So the prediction is on disk, sealed, before the run produces anything it could be fitted to. A
run directory that already has results or a start record is refused: one prediction, one run.

What this module does NOT do: run anything today. The planned matrix names, for each run, the v1
tool it would build on (`base_tool`) and what that tool cannot do yet (`needs`: for example
`ops.fault_injection` writes `results/M08/run_<i>`, which would overwrite v1 evidence, and
`ChaosSession` is EOS only). A run whose `needs` is non-empty is refused after the gate, with the
list. Closing the gaps edits tools outside this batch's allowed paths and is the owner's call.

The matrix (PREREG.md):
  P2-E-B1  out-of-orderness bound 0 / 60 / 120 s  x  pacing by rate and by speed-up  x  2 runs,
           >= 10^5 records each, `--poll-timeout` explicit and recorded in every run.
  P2-E-B3  20 exactly-once fault runs, 20 at-least-once kill runs (topics kept), and one run with
           an injected missing partition.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "V2" / "b01"
PREDICTION = "prediction.json"
SIDECAR = "prediction.json.sha256"
STARTED = "run_started.json"
RESULT_FILES = ("latency.parquet", "latency_fit.json", "accounting.json", STARTED)

BOUNDS_MS = (0, 60_000, 120_000)
B1_REPEATS = 2
B1_MESSAGES = 100_000  # PREREG P2-E-B1: at least 10^5 records per configuration
# The v1 latency matrix offered 3,600 msg/s (0.9 x the measured sustained rate, results/M05/
# hi_small/latency_matrix.json); 1440 is the replayer's documented "one day per minute".
DEFAULT_RATE = 3600.0
DEFAULT_SPEEDUP = 1440.0
EOS_FAULT_RUNS = 20
ALO_KILL_RUNS = 20


class PredictionGate(RuntimeError):
    """The run may not start: there is no sealed prediction that precedes it."""


class NotRunnable(RuntimeError):
    """The v1 tooling cannot do something this run needs (see `RunSpec.needs`)."""


@dataclass(frozen=True)
class RunSpec:
    id: str
    experiment: str  # P2-E-B1 | P2-E-B3
    kind: str
    params: dict[str, Any]
    needs: list[str]  # what the base tool cannot do yet; empty = it can
    base_tool: str
    command: tuple[str, ...] | None  # the command line when the tool can do it, else None


# --- the gate -----------------------------------------------------------------------------------


def check_prediction(run_dir: Path, started_at: float) -> str:
    """The prediction's sha256, or `PredictionGate` saying why the run may not start."""
    if not run_dir.is_dir():
        raise PredictionGate(f"{run_dir} does not exist: write and seal {PREDICTION} first")
    if any((run_dir / name).exists() for name in RESULT_FILES):
        raise PredictionGate(
            f"{run_dir} already has results or a start record: one prediction, one run"
        )
    pred, side = run_dir / PREDICTION, run_dir / SIDECAR
    if not pred.is_file():
        raise PredictionGate(f"{PREDICTION} does not exist in {run_dir}")
    body = pred.read_bytes()
    if not body.strip():
        raise PredictionGate(f"{pred} is empty")
    try:
        json.loads(body)
    except ValueError as exc:
        raise PredictionGate(f"{pred} is not valid JSON: {exc}") from exc
    if not side.is_file():
        raise PredictionGate(f"{SIDECAR} does not exist in {run_dir}: seal the prediction first")
    recorded = side.read_text().split()
    digest = hashlib.sha256(body).hexdigest()
    if not recorded or recorded[0] != digest:
        raise PredictionGate(
            f"{PREDICTION} does not match its sha256 sidecar: it was edited after sealing"
        )
    if side.stat().st_mtime >= started_at:
        raise PredictionGate(
            f"{SIDECAR} is not older than the run start: the prediction came too late"
        )
    return digest


def seal(run_dir: Path) -> Path:
    """Write the sidecar for an existing `prediction.json`. Never writes a prediction."""
    pred, side = run_dir / PREDICTION, run_dir / SIDECAR
    if not pred.is_file():
        raise PredictionGate(f"{pred} does not exist: there is nothing to seal")
    if side.exists():
        raise PredictionGate(f"{side} exists: a sealed prediction is not sealed twice")
    side.write_text(f"{hashlib.sha256(pred.read_bytes()).hexdigest()}  {PREDICTION}\n")
    return side


# --- the matrix ---------------------------------------------------------------------------------

_B1_NEEDS = [
    "out-of-orderness bound: eval.m05_latency_matrix / eval.m05_run.Session do not pass --ooo-ms "
    "(ops.flink_job.build_job_args supports it)",
    "pacing by speed-up with --jitter-seed: Session's replayer call does not pass either",
    "--poll-timeout: services/scorer/service.py has a constant POLL_S, no option (and "
    "services/scorer/main.py is outside this batch's paths)",
    "output under results/V2/b01/<run>: the matrix writes results/M05; ops.latency_table is not "
    "called at the end of a run",
]
_B3_COMMON = [
    "output under results/V2/b01/<run>: ops.fault_injection writes results/M08/run_<i>, which "
    "would overwrite the v1 evidence",
    "keep the topics: ChaosSession._teardown deletes them (scratch.delete_topics) unless asked",
    "the accounting inputs (offsets per boundary and partition at stop) are not collected by "
    "ChaosSession.collect",
]


def _spec_b1(
    bound: int, mode: str, value: float, repeat: int, messages: int, poll: float
) -> RunSpec:
    return RunSpec(
        id=f"b1-ooo{bound // 1000}-{mode}-r{repeat}",
        experiment="P2-E-B1",
        kind="latency-cold-cell",
        params={
            "ooo_ms": bound,
            "pacing": {"mode": mode, "value": value},
            "jitter_seed": repeat if mode == "speedup" else None,
            "messages": messages,
            "poll_timeout_s": poll,
            "repeat": repeat,
            "flink_mode": "eos",
        },
        needs=list(_B1_NEEDS),
        base_tool="eval.m05_latency_matrix (cold cell)",
        command=None,
    )


def _spec_b3(kind: str, n: int, poll: float) -> RunSpec:
    alo = kind == "alo-kill"
    missing = kind == "missing-partition"
    needs = list(_B3_COMMON)
    if alo:
        needs.append("ChaosSession is exactly-once only (Cell(mode='eos')); a kill run needs ALO")
    if missing:
        needs.append(
            "no injector hides one partition's records; which boundary and partition is the "
            "owner's decision, and ops.accounting.conservation must detect it"
        )
    return RunSpec(
        id=f"b3-{kind}" + ("" if missing else f"-{n:02d}"),
        experiment="P2-E-B3",
        kind=kind,
        params={
            "mode": "alo" if alo else "eos",
            "keep_topics": True,
            "seed": n,
            "poll_timeout_s": poll,
        },
        needs=needs,
        base_tool="ops.fault_injection",
        command=None,
    )


def build_matrix(
    *,
    poll_timeout_s: float,
    rate: float = DEFAULT_RATE,
    speedup: float = DEFAULT_SPEEDUP,
    messages: int = B1_MESSAGES,
) -> list[RunSpec]:
    """Every planned run, B1 first. `poll_timeout_s` has no default: it is recorded in each run."""
    if poll_timeout_s <= 0:
        raise ValueError("poll_timeout_s must be positive")
    runs = [
        _spec_b1(b, mode, value, k, messages, poll_timeout_s)
        for b in BOUNDS_MS
        for mode, value in (("rate", rate), ("speedup", speedup))
        for k in range(1, B1_REPEATS + 1)
    ]
    runs += [_spec_b3("eos-fault", n, poll_timeout_s) for n in range(1, EOS_FAULT_RUNS + 1)]
    runs += [_spec_b3("alo-kill", n, poll_timeout_s) for n in range(1, ALO_KILL_RUNS + 1)]
    runs.append(_spec_b3("missing-partition", 1, poll_timeout_s))
    return runs


def plan_status(
    runs: Sequence[RunSpec], results_dir: Path, started_at: float
) -> list[dict[str, Any]]:
    """The matrix as rows, each with its prediction state: sealed | missing | invalid (reason)."""
    rows = []
    for r in runs:
        try:
            check_prediction(results_dir / r.id, started_at)
            state = "sealed"
        except PredictionGate as exc:
            state = "missing" if "does not exist" in str(exc) else f"invalid: {exc}"
        rows.append({**asdict(r), "prediction": state})
    return rows


# --- starting a run -----------------------------------------------------------------------------


def _subprocess_executor(spec: RunSpec) -> int:
    import subprocess

    assert spec.command is not None
    return subprocess.run(spec.command, cwd=ROOT, check=False).returncode


def start_run(
    spec: RunSpec,
    results_dir: Path,
    *,
    executor: Callable[[RunSpec], int | None] = _subprocess_executor,
    started_at: float | None = None,
) -> int:
    """Gate, then capability check, then record the start and hand the run to `executor`.

    Raises `PredictionGate` (no sealed earlier prediction) or `NotRunnable` (the tool cannot do
    it yet) BEFORE anything is written or started."""
    started_at = time.time() if started_at is None else started_at
    run_dir = results_dir / spec.id
    digest = check_prediction(run_dir, started_at)
    if spec.needs or (spec.command is None and executor is _subprocess_executor):
        raise NotRunnable(f"{spec.id}: " + "; ".join(spec.needs or ["no command is defined"]))
    (run_dir / STARTED).write_text(
        json.dumps(
            {
                "run": spec.id,
                "started_at": started_at,
                "prediction_sha256": digest,
                "params": spec.params,
                "base_tool": spec.base_tool,
                "command": spec.command,
            },
            indent=1,
        )  # fmt: skip
        + "\n"
    )
    return int(executor(spec) or 0)


# --- command line -------------------------------------------------------------------------------


def _seal_main(argv: Sequence[str]) -> int:
    p = argparse.ArgumentParser(prog="run_b01 seal", description="hash a written prediction.json")
    p.add_argument("--run", required=True)
    p.add_argument("--results-dir", type=Path, default=RESULTS)
    args = p.parse_args(argv)
    try:
        print(seal(args.results_dir / args.run))
    except PredictionGate as exc:
        print(exc, file=sys.stderr)
        return 2
    return 0


def main(
    argv: Sequence[str] | None = None,
    *,
    executor: Callable[[RunSpec], int | None] = _subprocess_executor,
) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv and argv[0] == "seal":
        return _seal_main(argv[1:])
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--poll-timeout", type=float, required=True, help="the scorer's poll timeout, s")
    p.add_argument("--dry-run", action="store_true", help="print the planned matrix, start nothing")
    p.add_argument("--run", help="the id of one planned run to start")
    p.add_argument("--json", action="store_true", help="with --dry-run: machine-readable")
    p.add_argument("--rate", type=float, default=DEFAULT_RATE)
    p.add_argument("--speedup", type=float, default=DEFAULT_SPEEDUP)
    p.add_argument("--messages", type=int, default=B1_MESSAGES)
    p.add_argument("--results-dir", type=Path, default=RESULTS)
    args = p.parse_args(argv)
    if args.poll_timeout <= 0:
        p.error("--poll-timeout must be positive")

    runs = build_matrix(
        poll_timeout_s=args.poll_timeout,
        rate=args.rate,
        speedup=args.speedup,
        messages=args.messages,
    )
    if args.dry_run or not args.run:
        rows = plan_status(runs, args.results_dir, time.time())
        if args.json:
            print(json.dumps({"poll_timeout_s": args.poll_timeout, "runs": rows}, indent=1))
        else:
            print(f"poll timeout {args.poll_timeout}s; {len(rows)} planned runs (nothing started)")
            for r in rows:
                print(f"  {r['id']:<24} {r['experiment']:<8} {r['kind']:<18} "
                      f"prediction: {r['prediction']:<8} needs: {len(r['needs'])}")  # fmt: skip
        return 0
    by_id = {r.id: r for r in runs}
    if args.run not in by_id:
        p.error(f"unknown run {args.run!r}; --dry-run lists them")
    try:
        return start_run(by_id[args.run], args.results_dir, executor=executor)
    except PredictionGate as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    except NotRunnable as exc:
        print(f"refused: the v1 tooling cannot do this yet: {exc}", file=sys.stderr)
        return 3


if __name__ == "__main__":
    raise SystemExit(main())
