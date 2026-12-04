"""ops/fault_injection.py: the plan (pure) and the injector (fake session, docker and clock)."""

import pytest

from ops import fault_injection as fi
from ops import flink_job

pytestmark = pytest.mark.unit


def test_plan_is_deterministic_per_seed_and_differs_across_seeds():
    assert fi.plan_faults(3, 4, 300) == fi.plan_faults(3, 4, 300)
    assert fi.plan_faults(3, 4, 300) != fi.plan_faults(4, 4, 300)


@pytest.mark.parametrize("seed", range(25))
def test_plan_respects_margin_gap_and_sorting(seed):
    plan = fi.plan_faults(seed, 4, 300)
    times = [f.at_s for f in plan]
    assert times == sorted(times)
    assert times[0] >= fi.MARGIN_S - 0.05 and times[-1] <= 300 - fi.MARGIN_S + 0.05
    assert all(b - a >= fi.MIN_GAP_S - 0.15 for a, b in zip(times, times[1:], strict=False))


@pytest.mark.parametrize("seed", range(10))
def test_four_faults_are_four_different_kinds(seed):
    assert len({f.kind for f in fi.plan_faults(seed, 4, 300)}) == 4


def test_more_faults_than_kinds_cycles_through_all_kinds_first():
    plan = fi.plan_faults(1, 7, 600)
    assert {f.kind for f in plan[:5]} | {f.kind for f in plan} == set(fi.KINDS)
    assert len(plan) == 7


def test_targets_and_downtimes_fit_the_kind():
    seen = {}
    for seed in range(60):
        for f in fi.plan_faults(seed, 5, 400):
            seen[f.kind] = f
            if f.kind in ("flink_tm_kill", "redpanda_restart"):
                assert f.downtime_s is None and f.target.startswith("stream-aml-")
            else:
                assert fi.DOWNTIME_RANGE_S[0] <= f.downtime_s <= fi.DOWNTIME_RANGE_S[1]
            if f.kind == "connector_kill":
                assert f.target in ("connector_A", "connector_B")
    assert set(seen) == set(fi.KINDS)
    assert seen["scorer_kill"].target == "scorer" and seen["alerts_kill"].target == "alerts"


def test_window_too_small_for_the_faults_is_refused_loudly():
    with pytest.raises(ValueError, match="cannot hold"):
        fi.plan_faults(1, 4, 60)
    assert fi.plan_faults(1, 0, 5) == []


def test_window_shrinks_to_the_golden_replay():
    assert fi.window_for(300, None) == 300
    assert fi.window_for(300, 100) == 90
    assert fi.window_for(300, 1000) == 300


# --- the injector ------------------------------------------------------------------------------


class Clock:
    def __init__(self):
        self.t = 0.0

    def now(self):
        return self.t

    def sleep(self, s):
        self.t += s


class FakeReplayer:
    def __init__(self, running=True):
        self.running = running

    def poll(self):
        return None if self.running else 0


class FakeSession:
    def __init__(self):
        self.replayer = FakeReplayer()
        self.log = []

    def kill(self, name):
        self.log.append(("kill", name))
        return 4242

    def spawn(self, name):
        self.log.append(("spawn", name))


def run_injector(plan, docker, session=None, monkeypatch=None):
    clock = Clock()
    session = session or FakeSession()
    inj = fi.Injector(session, plan, docker=docker, clock=clock.now, sleep=clock.sleep)
    inj.start()
    out = inj.finish()
    return out["events"], session, clock


def test_process_kill_kills_waits_then_spawns_and_logs_the_timeline():
    plan = [
        fi.Fault(5.0, "scorer_kill", "scorer", 3.0),
        fi.Fault(40.0, "connector_kill", "connector_B", 2.0),
    ]
    events, session, clock = run_injector(plan, docker=lambda c: "")
    assert session.log == [
        ("kill", "scorer"), ("spawn", "scorer"), ("kill", "connector_B"), ("spawn", "connector_B"),
    ]  # fmt: skip
    assert [e["kind"] for e in events] == ["scorer_kill", "connector_kill"]
    assert all(e["ok"] and e["during_replay"] for e in events)
    assert events[0]["pid_killed"] == 4242 and events[0]["restarted_by"] == "injector"
    assert events[0]["fired_at_s"] == 5.0 and events[1]["fired_at_s"] == 40.0


def test_redpanda_restart_uses_docker_restart():
    calls = []
    events, _, _ = run_injector(
        [fi.Fault(1.0, "redpanda_restart", "stream-aml-redpanda-1", None)],
        docker=lambda c: calls.append(c) or "",
    )
    assert calls == [["restart", "stream-aml-redpanda-1"]] and events[0]["ok"]


@pytest.mark.parametrize("running,by,starts", [("true", "compose", 0), ("false", "injector", 1)])
def test_taskmanager_kill_records_who_brought_it_back(monkeypatch, running, by, starts):
    monkeypatch.setattr(flink_job, "taskmanager_ids", lambda *a, **k: {"tm-old"})
    monkeypatch.setattr(flink_job, "wait_new_taskmanager", lambda known, t, *a, **k: 12.0)
    calls = []

    def docker(cmd):
        calls.append(cmd)
        return running if cmd[0] == "inspect" else ""

    events, _, _ = run_injector([fi.Fault(2.0, "flink_tm_kill", "tm", None)], docker)
    assert calls[0] == ["kill", "tm"]
    assert sum(c[0] == "start" for c in calls) == starts
    assert events[0]["restarted_by"] == by and events[0]["ok"]


def test_a_fault_that_fails_is_recorded_not_raised_and_the_next_still_fires():
    def docker(cmd):
        raise RuntimeError("docker is down")

    plan = [
        fi.Fault(1.0, "redpanda_restart", "r", None),
        fi.Fault(30.0, "scorer_kill", "scorer", 2.0),
    ]
    events, session, _ = run_injector(plan, docker)
    assert events[0]["ok"] is False and "docker is down" in events[0]["error"]
    assert events[1]["ok"] is True and ("spawn", "scorer") in session.log


def test_a_fault_after_the_replay_ended_is_flagged():
    s = FakeSession()
    s.replayer = FakeReplayer(running=False)
    events, _, _ = run_injector([fi.Fault(1.0, "scorer_kill", "scorer", 2.0)], lambda c: "", s)
    assert events[0]["during_replay"] is False


# --- a golden run is only comparable with a run of the same settings ---------------------------


def _golden(**over):
    meta = {"model_version": "3", "speedup": 600, "slice": ["2022-09-05", "2022-09-07"],
            "flink": {"idleness_ms": 0}, "scorer": {"inference_threads": 1}}  # fmt: skip
    return {**meta, **over}


def test_the_golden_run_must_match_model_speed_slice_idleness_and_inference_threads():
    from ops import chaos_session as cs

    cs.check_golden_matches(_golden(), "3", 600, cs.SLICE)
    no_flink = {k: v for k, v in _golden().items() if k != "flink"}
    for bad in (
        _golden(model_version="4"),
        _golden(speedup=20000),
        _golden(slice=["a", "b"]),
        _golden(flink={"idleness_ms": 10000}),
        _golden(scorer={"inference_threads": 8}),
        {k: v for k, v in _golden().items() if k != "scorer"},  # a golden run before the pin
        no_flink,
    ):
        with pytest.raises(RuntimeError, match="golden"):
            cs.check_golden_matches(bad, "3", 600, cs.SLICE)


def test_the_harness_runs_flink_without_source_idleness():
    """With idleness the drain's MAX watermark is ignored and the last ~2 event-minutes are never
    scored (measured: 954 of 482,650); the harness must not use it."""
    from ops import chaos_session as cs

    assert cs.IDLENESS_MS == 0
