"""ops/onboard_timer.py: steps, code changes, pauses and the result file (M10 A5)."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from ops import onboard_timer as t

pytestmark = pytest.mark.unit

T0 = datetime(2026, 12, 5, 9, 0, tzinfo=UTC)


class Clock:
    def __init__(self) -> None:
        self.now = T0

    def __call__(self) -> datetime:
        return self.now

    def advance(self, minutes: float) -> None:
        self.now += timedelta(minutes=minutes)


@pytest.fixture()
def run(tmp_path: Path):  # noqa: ANN201
    clock = Clock()
    paths = {"path": tmp_path / "state.json"}
    return clock, paths, tmp_path


def test_steps_are_timed_and_the_total_is_the_wall_time(run) -> None:  # noqa: ANN001
    clock, p, tmp = run
    t.start("X", now=clock, **p)
    t.step("read sample", now=clock, **p)
    clock.advance(7)
    t.step("write mapping", now=clock, **p)
    clock.advance(20.5)
    state = t.load(p["path"])
    state["stopped_at"] = (clock.now + timedelta(minutes=2.5)).isoformat()
    state["steps"].append({"name": "x", "minutes": 0})  # a stray step must not matter below
    clock.advance(2.5)
    doc = t.result(
        {**state, "steps": state["steps"][:-1], "open_step": None}, preaudit=tmp / "none.json"
    )
    assert doc["total_minutes"] == 30.0 and doc["within_target"] is True
    assert doc["code_change_count"] == 0 and doc["target_code_changes"] == 0
    assert doc["steps"][0]["name"] == "read sample" and doc["steps"][0]["minutes"] == 7.0


def test_stop_writes_the_file_with_the_platform_fixes(run, monkeypatch) -> None:  # noqa: ANN001
    clock, p, tmp = run
    pre = tmp / "pre.json"
    pre.write_text(
        json.dumps(
            {
                "fix_commits": {"registry": "abc"},
                "assumptions": [
                    {"id": "P1", "area": "registry", "status": "fixed", "fix_sha": "abc"},
                    {"id": "P5", "area": "compose", "status": "config (not code)", "fix_sha": None},
                ],
            }
        )
    )
    t.start("X", now=clock, **p)
    t.step("one", now=clock, **p)
    clock.advance(65)
    out = tmp / "onboarding.json"
    doc = t.stop(out=out, now=clock, preaudit=pre, **p)
    written = json.loads(out.read_text())
    assert written["total_minutes"] == 65.0 and written["within_target"] is False
    assert written["platform_fixes_before_clock"]["commits"] == {"registry": "abc"}
    assert [a["id"] for a in written["platform_fixes_before_clock"]["assumptions_fixed"]] == ["P1"]
    assert written["platform_fixes_before_clock"]["outside_the_timed_total"] is True
    assert written["git_sha"] and written["timestamp"] and doc["steps"][0]["minutes"] == 65.0


def test_a_code_change_is_recorded_with_its_step_and_a_pause_is_not_hidden(run) -> None:  # noqa: ANN001
    clock, p, tmp = run
    t.start("X", now=clock, **p)
    t.step("mapping", now=clock, **p)
    clock.advance(10)
    t.code_change("added an operation to the engine", pause=True, now=clock, **p)
    with pytest.raises(t.TimerError, match="paused"):
        t.step("next", now=clock, **p)
    clock.advance(15)
    t.resume(now=clock, **p)
    clock.advance(5)
    doc = t.stop(out=tmp / "o.json", now=clock, preaudit=tmp / "none.json", **p)
    assert doc["code_change_count"] == 1
    change = doc["code_changes"][0]
    assert change["step"] == "mapping" and change["minutes_into_the_run"] == 10.0
    assert doc["wall_minutes"] == 30.0 and doc["paused_minutes"] == 15.0
    assert doc["total_minutes"] == 15.0
    assert doc["steps"][0]["minutes"] == 15.0 and doc["steps"][0]["paused_minutes_inside"] == 15.0


def test_a_code_change_without_a_pause_leaves_the_clock_running(run) -> None:  # noqa: ANN001
    clock, p, tmp = run
    t.start("X", now=clock, **p)
    clock.advance(4)
    t.code_change("edited a .py file", now=clock, **p)
    clock.advance(6)
    doc = t.stop(out=tmp / "o.json", now=clock, preaudit=tmp / "none.json", **p)
    assert doc["code_change_count"] == 1 and doc["total_minutes"] == 10.0


def test_misuse_is_refused(run) -> None:  # noqa: ANN001
    clock, p, tmp = run
    with pytest.raises(t.TimerError, match="start"):
        t.step("x", now=clock, **p)
    t.start("X", now=clock, **p)
    with pytest.raises(t.TimerError, match="already running"):
        t.start("X", now=clock, **p)
    with pytest.raises(t.TimerError, match="say what"):
        t.code_change(" ", now=clock, **p)
    with pytest.raises(t.TimerError, match="not paused"):
        t.resume(now=clock, **p)
    t.stop(out=tmp / "o.json", now=clock, preaudit=tmp / "none.json", **p)
    with pytest.raises(t.TimerError, match="stopped"):
        t.step("late", now=clock, **p)
    assert "stopped" in t.status(now=clock, **p)
