"""The rules of the restart test (M04 step 9, `tests/parity/run_restart.py`).

A bounded job reads a filled input topic; the TaskManager is killed at a random moment of the run;
the job must recover from its last checkpoint and finish. A run COUNTS only if the kill really made
the job restore (otherwise nothing was tested). Under EOS every input must appear exactly once in
the output read with `read_committed`, and every value must equal a clean run's. Under ALO
duplicates are expected and recorded, but nothing may be lost or different.

Pure functions (tested in tests/unit/test_restart_plan.py) and the docker kill at the bottom (not
run against a job yet).
"""

from __future__ import annotations

import json
import random
import subprocess
import time
from collections.abc import Sequence
from typing import Any

from eval.m04_parity import counter_failures

MIN_BASELINE_S = 10.0
KILL_WINDOW = (0.2, 0.8)  # fraction of the baseline run's duration
TM = "stream-aml-flink-taskmanager-1"


def choose_kill_time(rng: random.Random, baseline_seconds: float) -> float:
    """Seconds after the job starts at which to kill: uniform over the middle of the clean run."""
    if baseline_seconds < MIN_BASELINE_S:
        raise ValueError(
            f"the clean run took {baseline_seconds:.1f} s: too short to kill inside "
            f"(need at least {MIN_BASELINE_S:.0f} s); replay more days"
        )
    lo, hi = KILL_WINDOW
    return rng.uniform(lo * baseline_seconds, hi * baseline_seconds)


def classify_return(running_after_grace: bool) -> str:
    """Who brought the TaskManager back: the restart policy, or the harness (`docker start`)."""
    return "policy" if running_after_grace else "harness"


def judge_run(run: dict[str, Any]) -> dict[str, Any]:
    """The verdict of one run record (fields: see tests/unit/test_restart_plan.py::run)."""
    mode = run["mode"]
    why = []
    if not run["kill_happened"]:
        why.append("the TaskManager was never killed")
    elif run["checkpoints_restored"] < 1:
        why.append(
            "the job did not restore from a checkpoint after the kill (it may have ended first)"
        )
    valid = not why
    eo = run["exactly_once"]
    base = run["vs_baseline"]
    values_equal = (
        base["rows_compared"] > 0
        and base["rows_fully_equal"] == base["rows_compared"]
        and base["missing_in_flink"]["count"] == 0
        and base["extra_in_flink"]["count"] == 0
        and base["duplicate_ids_with_different_values"] == 0
    )
    finished = run["job_state"] == "FINISHED"
    # a counter nobody could read is not evidence that nothing was dropped; here only readability is
    # judged (zero=()): the exactly-once report is what judges losses and duplicates
    counters_unreadable = counter_failures(run.get("counters"), zero=())
    if mode == "eos":
        passed = valid and finished and eo["exactly_once"] and values_equal
    else:
        passed = (
            valid and finished and eo["missing"] == 0 and eo["unexpected"] == 0 and values_equal
        )
    passed = passed and not counters_unreadable
    return {
        "valid": valid,
        "why_not_valid": "; ".join(why),
        "job_finished": finished,
        "exactly_once": bool(eo["exactly_once"]),
        "duplicates_recorded": eo["duplicates"],
        "values_equal_to_baseline": values_equal,
        "counters_readable": not counters_unreadable,
        "counter_failures": counters_unreadable,
        "passed": bool(passed),
    }


def summarize(runs: Sequence[dict[str, Any]], required_eos: int = 5) -> dict[str, Any]:
    """The verdict of the whole test from the judged runs (each carries its `mode`)."""
    eos = [r for r in runs if r["mode"] == "eos"]
    alo = [r for r in runs if r["mode"] == "alo"]
    eos_valid = sum(1 for r in eos if r["valid"])
    eos_passed = sum(1 for r in eos if r["passed"])
    return {
        "eos_runs": len(eos),
        "eos_valid": eos_valid,
        "eos_passed": eos_passed,
        "required_eos_passes": required_eos,
        "alo_runs": len(alo),
        "alo_duplicates_recorded": [r["duplicates_recorded"] for r in alo],
        "alo_passed": all(r["passed"] for r in alo),
        "passed": bool(eos_passed >= required_eos and len(eos) >= required_eos),
    }


# --- docker (needs the stack) ----------------------------------------------------------------


def _inspect() -> dict[str, Any]:
    out = subprocess.run(["docker", "inspect", TM], capture_output=True, text=True, check=True)
    info = json.loads(out.stdout)[0]
    return {
        "running": info["State"]["Running"],
        "started_at": info["State"]["StartedAt"],
        "restart_count": info["RestartCount"],
        "oom_killed": info["State"]["OOMKilled"],
        "exit_code": info["State"]["ExitCode"],
    }


def kill_taskmanager(grace_s: float = 8.0, wait_registered: Any = None) -> dict[str, Any]:
    """`docker kill` the TaskManager; if the restart policy has not brought it back within
    `grace_s`, `docker start` it. Records which happened, the downtime as the harness saw it, and
    Docker's own RestartCount / OOMKilled / exit code after the restart.

    Whether `restart: on-failure:5` restarts a container that was `docker kill`ed was not confirmed
    before this ran; the record says what actually happened.
    """
    before = _inspect()
    killed_at = time.time()
    subprocess.run(["docker", "kill", TM], capture_output=True, text=True, check=True)
    deadline = killed_at + grace_s
    running = False
    while time.time() < deadline:
        time.sleep(0.5)
        if _inspect()["running"]:
            running = True
            break
    by = classify_return(running)
    if not running:
        subprocess.run(["docker", "start", TM], capture_output=True, text=True, check=True)
    running_again_at = time.time()
    if running:
        running_again_at = time.time()
    registered_s = None
    if wait_registered is not None:
        registered_s = wait_registered()
    after = _inspect()
    return {
        "killed_at_epoch_s": killed_at,
        "restarted_by": by,
        "grace_s": grace_s,
        "seconds_until_running_seen": round(running_again_at - killed_at, 3),
        "seconds_until_registered_with_jobmanager": registered_s,
        "docker_before": before,
        "docker_after": after,
    }
