"""The nightly retrain as one list of steps (M07 §3).

    uv run python -m ops.nightly --as-of 2022-09-08 [--db aml_m07_hi_small] [--test-access]
        [--dry-run]                                   (or: make retrain AS_OF=2022-09-08)

build the label-delayed training set -> train the challenger -> run the promotion gate (which also
logs the outcome: "notify"). Each step is its own process, the same commands the `train_nightly`
DAG runs, so `make retrain` and Airflow cannot drift apart. "Nightly" means a replay day: `--as-of`
is an event-time date, and the DAG is triggered at replay-day boundaries.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
Runner = Callable[[list[str]], str]


def last_json(output: str) -> dict[str, Any]:
    """The last JSON object a step printed (Spark writes its progress bar on the same line)."""
    for line in reversed(output.splitlines()):
        start = line.find("{")
        if start >= 0:
            try:
                found = json.loads(line[start:])
            except json.JSONDecodeError:
                continue
            if isinstance(found, dict):
                return found
    raise RuntimeError("the step printed no result line")


def run_command(command: list[str]) -> str:
    """Run one step, echoing its output; raises on a non-zero exit."""
    done = subprocess.run(command, cwd=ROOT, stdout=subprocess.PIPE, text=True)
    sys.stdout.write(done.stdout)
    if done.returncode:
        raise RuntimeError(f"{command[2]} exited with {done.returncode}")
    return done.stdout


def _module(name: str, *args: str) -> list[str]:
    return [sys.executable, "-m", name, *args]


def build_command(
    ds: str, as_of: str, delay_days: int, db: str | None, test_access: bool
) -> list[str]:
    command = _module(
        "batch.spark.build_training_set",
        "--ds", ds, "--as-of", as_of, "--label-delay-days", str(delay_days),
    )  # fmt: skip
    command += ["--db", db] if db else []
    return command + (["--test-access"] if test_access else [])


def retrain_command(ds: str, build_id: str, test_access: bool) -> list[str]:
    command = _module("ml.retrain", "--ds", ds, "--build-id", build_id)
    return command + (["--test-access"] if test_access else [])


def promote_command(ds: str, run_dir: str, db: str | None, dry_run: bool) -> list[str]:
    command = _module("ml.promote", "--ds", ds, "--run-dir", run_dir)
    command += ["--db", db] if db else []
    return command + (["--dry-run"] if dry_run else [])


def check_date(as_of: str) -> str:
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", as_of):
        raise ValueError(f"as_of must be YYYY-MM-DD, got {as_of!r}")
    date.fromisoformat(as_of)
    return as_of


def train_nightly(
    as_of: str,
    *,
    ds: str = "hi_small",
    delay_days: int = 2,
    db: str | None = None,
    test_access: bool = False,
    dry_run: bool = False,
    run: Runner = run_command,
) -> dict[str, Any]:
    check_date(as_of)
    built = last_json(run(build_command(ds, as_of, delay_days, db, test_access)))
    trained = last_json(run(retrain_command(ds, built["build_id"], test_access)))
    notify = last_json(run(promote_command(ds, trained["run_dir"], db, dry_run)))
    return {
        "as_of": as_of,
        "build_id": built["build_id"],
        "model_version": trained["model_version"],
        "run_dir": trained["run_dir"],
        "notify": notify,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--as-of", required=True)
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--label-delay-days", type=int, default=2)
    p.add_argument("--db", help="the case database: its decisions and its bank thresholds")
    p.add_argument("--test-access", action="store_true")
    p.add_argument("--dry-run", action="store_true", help="the gate decides but changes nothing")
    args = p.parse_args(argv)
    out = train_nightly(
        args.as_of, ds=args.ds, delay_days=args.label_delay_days, db=args.db,
        test_access=args.test_access, dry_run=args.dry_run,
    )  # fmt: skip
    print(json.dumps(out))
    return 0


if __name__ == "__main__":
    sys.exit(main())
