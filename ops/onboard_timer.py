"""The stopwatch of the timed onboarding (M10 §2, D87): steps, code changes, one result file.

    uv run python -m ops.onboard_timer start --bank C       # the clock starts
    uv run python -m ops.onboard_timer step "read sample"   # closes the open step, opens this one
    uv run python -m ops.onboard_timer code-change "added X to the engine" [--pause]
    uv run python -m ops.onboard_timer resume               # after --pause
    uv run python -m ops.onboard_timer status
    uv run python -m ops.onboard_timer stop                 # writes results/M10/onboarding.json

What counts as a code change is fixed in D87 (a): an edit to a .py, .java, .ts, .tsx or .sql file or
to the mapping engine. A YAML mapping, a config file, a compose block, a Prometheus target and
creating or growing a topic are config. `code-change` only records; with `--pause` the clock also
stops until `resume` (M10 §2: "stop the clock"), and the paused minutes are reported separately,
never hidden in a step. The result carries the platform fixes made BEFORE the clock
(`results/M10/onboarding_preaudit.json`), so the total is read with them.

Times come from the system clock when a command runs; the state is one JSON file under `var/`.
Nothing here knows any bank's format.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / "var" / "m10" / "onboard_timer.json"
RESULT = ROOT / "results" / "M10" / "onboarding.json"
PREAUDIT = ROOT / "results" / "M10" / "onboarding_preaudit.json"
TARGET_MINUTES = 60
Clock = Callable[[], datetime]


def _now() -> datetime:
    return datetime.now(UTC)


def _minutes(a: str, b: str) -> float:
    return (datetime.fromisoformat(b) - datetime.fromisoformat(a)).total_seconds() / 60


class TimerError(RuntimeError):
    pass


def load(path: Path = STATE) -> dict[str, Any]:
    if not path.is_file():
        raise TimerError("no timer is running: `start` first")
    return json.loads(path.read_text())


def _save(state: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, indent=2) + "\n")


def _require_running(state: dict[str, Any]) -> None:
    if state.get("stopped_at"):
        raise TimerError("the timer is stopped")
    if state.get("paused_since"):
        raise TimerError("the clock is paused: `resume` first")


def start(
    bank: str, *, path: Path = STATE, now: Clock = _now, force: bool = False
) -> dict[str, Any]:
    if path.is_file() and not force and not load(path).get("stopped_at"):
        raise TimerError("a timer is already running (`stop` it, or start with --force)")
    t = now().isoformat()
    state = {
        "bank": bank,
        "started_at": t,
        "steps": [],
        "open_step": None,
        "code_changes": [],
        "pauses": [],
        "paused_since": None,
        "stopped_at": None,
    }
    _save(state, path)
    return state


def step(name: str, *, path: Path = STATE, now: Clock = _now) -> dict[str, Any]:
    state = load(path)
    _require_running(state)
    t = now().isoformat()
    _close_step(state, t)
    state["open_step"] = {"name": name, "started_at": t, "pause_minutes": 0.0}
    _save(state, path)
    return state


def _close_step(state: dict[str, Any], at: str) -> None:
    open_ = state["open_step"]
    if open_ is None:
        return
    state["steps"].append(
        {
            "name": open_["name"],
            "started_at": open_["started_at"],
            "ended_at": at,
            "minutes": round(_minutes(open_["started_at"], at) - open_["pause_minutes"], 3),
            "paused_minutes_inside": round(open_["pause_minutes"], 3),
        }
    )
    state["open_step"] = None


def code_change(
    description: str, *, pause: bool = False, path: Path = STATE, now: Clock = _now
) -> dict[str, Any]:
    if not description.strip():
        raise TimerError("say what changed")
    state = load(path)
    _require_running(state)
    t = now().isoformat()
    state["code_changes"].append(
        {
            "at": t,
            "description": description.strip(),
            "step": (state["open_step"] or {}).get("name"),
            "minutes_into_the_run": round(_minutes(state["started_at"], t), 3),
            "paused_the_clock": pause,
        }
    )
    if pause:
        state["paused_since"] = t
    _save(state, path)
    return state


def resume(*, path: Path = STATE, now: Clock = _now) -> dict[str, Any]:
    state = load(path)
    if not state.get("paused_since"):
        raise TimerError("the clock is not paused")
    t = now().isoformat()
    minutes = _minutes(state["paused_since"], t)
    state["pauses"].append({"from": state["paused_since"], "to": t, "minutes": round(minutes, 3)})
    if state["open_step"] is not None:
        state["open_step"]["pause_minutes"] += minutes
    state["paused_since"] = None
    _save(state, path)
    return state


def _git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout.strip()


def result(state: dict[str, Any], *, preaudit: Path = PREAUDIT) -> dict[str, Any]:
    """The onboarding record of a finished timer. Pure: the file is written by `stop`."""
    paused = sum(p["minutes"] for p in state["pauses"])
    wall = _minutes(state["started_at"], state["stopped_at"])
    total = round(wall - paused, 3)
    fixes: dict[str, Any] = {"note": "results/M10/onboarding_preaudit.json is absent"}
    if preaudit.is_file():
        audit = json.loads(preaudit.read_text())
        fixes = {
            "source": "results/M10/onboarding_preaudit.json (D88)",
            "commits": audit.get("fix_commits", {}),
            "assumptions_fixed": [
                {"id": a["id"], "area": a["area"], "sha": a["fix_sha"]}
                for a in audit.get("assumptions", [])
                if a.get("status") == "fixed"
            ],
            "outside_the_timed_total": True,
        }
    changes = state["code_changes"]
    return {
        "check": "M10 T10: Bank onboarding timed, code changes counted (D87)",
        "bank": state["bank"],
        "started_at": state["started_at"],
        "stopped_at": state["stopped_at"],
        "total_minutes": total,
        "wall_minutes": round(wall, 3),
        "paused_minutes": round(paused, 3),
        "target_minutes": TARGET_MINUTES,
        "within_target": total <= TARGET_MINUTES,
        "steps": state["steps"],
        "code_change_count": len(changes),
        "code_changes": changes,
        "target_code_changes": 0,
        "platform_fixes_before_clock": fixes,
        "dataset": "none (a sample file and one replayed day)",
        "config": {"definition_of_code_change": "D87 a"},
    }


def stop(
    *, path: Path = STATE, out: Path = RESULT, now: Clock = _now, preaudit: Path = PREAUDIT
) -> dict[str, Any]:
    from batch.spark import common

    state = load(path)
    if state.get("stopped_at"):
        raise TimerError("already stopped")
    if state.get("paused_since"):
        raise TimerError("the clock is paused: `resume` first")
    t = now().isoformat()
    _close_step(state, t)
    state["stopped_at"] = t
    _save(state, path)
    doc = {
        **result(state, preaudit=preaudit),
        "git_sha_at_stop": _git("rev-parse", "HEAD"),
        **common.provenance(),
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    common.write_json(out, doc)
    return doc


def status(*, path: Path = STATE, now: Clock = _now) -> str:
    state = load(path)
    end = state.get("stopped_at") or now().isoformat()
    lines = [
        f"bank {state['bank']}: {_minutes(state['started_at'], end):.1f} min wall, "
        f"{len(state['code_changes'])} code change(s), "
        + ("PAUSED" if state["paused_since"] else "stopped" if state["stopped_at"] else "running")
    ]
    lines += [f"  done  {s['name']}: {s['minutes']:.1f} min" for s in state["steps"]]
    if state["open_step"]:
        lines.append(f"  open  {state['open_step']['name']}")
    lines += [f"  CODE  {c['description']} ({c['step']})" for c in state["code_changes"]]
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("start")
    s.add_argument("--bank", required=True)
    s.add_argument("--force", action="store_true")
    sub.add_parser("step").add_argument("name")
    c = sub.add_parser("code-change")
    c.add_argument("description")
    c.add_argument("--pause", action="store_true")
    for name in ("resume", "status", "stop"):
        sub.add_parser(name)
    args = p.parse_args(argv)
    try:
        if args.cmd == "start":
            start(args.bank, force=args.force)
            print(f"clock started for bank {args.bank}")
        elif args.cmd == "step":
            step(args.name)
            print(f"step: {args.name}")
        elif args.cmd == "code-change":
            code_change(args.description, pause=args.pause)
            print("code change recorded" + (" (clock paused: `resume`)" if args.pause else ""))
        elif args.cmd == "resume":
            resume()
            print("clock running")
        elif args.cmd == "status":
            print(status())
        else:
            doc = stop()
            print(
                f"{doc['total_minutes']} min, {doc['code_change_count']} code change(s) "
                f"-> {RESULT.relative_to(ROOT)}"
            )
    except TimerError as exc:
        print(f"onboard_timer: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
