"""M04: the restart test's rules (eval/m04_restart.py): when to kill, and what counts as a pass.

The verdict is the whole point of the test, so it is pinned here on hand-made run records: a kill
that never caused a recovery proves nothing, an EOS run with one duplicate fails, and an ALO run is
allowed its duplicates but not a lost or wrong record.
"""

import random

import pytest

from eval.m04_restart import (
    choose_kill_time,
    classify_return,
    judge_run,
    summarize,
)

pytestmark = pytest.mark.unit


def vs_baseline(
    compared: int = 10,
    equal: int = 10,
    missing: int = 0,
    extra: int = 0,
    dup_rows: int = 0,
    conflicts: int = 0,
) -> dict:
    return {
        "rows_compared": compared,
        "rows_fully_equal": equal,
        "missing_in_flink": {"count": missing},
        "extra_in_flink": {"count": extra},
        "duplicate_rows_in_flink": dup_rows,
        "duplicate_ids_with_different_values": conflicts,
    }


def eo(missing: int = 0, duplicates: int = 0, unexpected: int = 0) -> dict:
    return {
        "missing": missing,
        "duplicates": duplicates,
        "unexpected": unexpected,
        "exactly_once": not (missing or duplicates or unexpected),
    }


def run(**kw: object) -> dict:
    base = {
        "mode": "eos",
        "job_state": "FINISHED",
        "kill_happened": True,
        "checkpoints_restored": 1,
        "counters": {"late_legs": 0, "orphan_halves": 0, "duplicates_dropped": 0},
        "exactly_once": eo(),
        "vs_baseline": vs_baseline(),
    }
    return {**base, **kw}


# --- when to kill ----------------------------------------------------------------------------


def test_the_kill_time_is_inside_the_middle_of_the_baseline_run() -> None:
    rng = random.Random(1)
    times = [choose_kill_time(rng, 100.0) for _ in range(200)]
    assert all(20.0 <= t <= 80.0 for t in times)
    assert max(times) - min(times) > 30  # it really varies


def test_the_kill_time_is_reproducible_from_the_seed() -> None:
    assert choose_kill_time(random.Random(7), 60.0) == choose_kill_time(random.Random(7), 60.0)


@pytest.mark.parametrize("baseline", [0.0, 5.0, 9.9])
def test_a_baseline_too_short_to_kill_inside_is_refused(baseline: float) -> None:
    with pytest.raises(ValueError, match="too short"):
        choose_kill_time(random.Random(1), baseline)


# --- who restarted the TaskManager -----------------------------------------------------------


def test_the_restart_is_credited_to_the_policy_only_if_it_came_back_by_itself() -> None:
    assert classify_return(running_after_grace=True) == "policy"
    assert classify_return(running_after_grace=False) == "harness"


# --- the verdict of one run ------------------------------------------------------------------


def test_a_clean_eos_run_passes() -> None:
    v = judge_run(run())
    assert v["valid"] and v["exactly_once"] and v["values_equal_to_baseline"] and v["passed"]


@pytest.mark.parametrize(
    "counters",
    [
        None,
        {},
        {"late_legs": 0, "orphan_halves": 0, "duplicates_dropped": None},
        {"late_legs": None, "orphan_halves": 0, "duplicates_dropped": 0},
        {"late_legs": 0, "orphan_halves": 0},
    ],
)
def test_a_run_whose_counters_could_not_be_read_does_not_pass(counters: object) -> None:
    v = judge_run(run(counters=counters))
    assert v["passed"] is False and v["counters_readable"] is False and v["counter_failures"]
    # everything else about the run is fine: it is the unreadable counter that fails it
    assert v["valid"] and v["exactly_once"] and v["values_equal_to_baseline"]


def test_a_run_with_no_counters_field_at_all_does_not_pass() -> None:
    record = run()
    del record["counters"]
    assert judge_run(record)["passed"] is False


def test_readable_zero_counters_pass_and_say_so() -> None:
    v = judge_run(run())
    assert v["counters_readable"] is True and v["counter_failures"] == []


def test_a_kill_that_caused_no_restore_does_not_count() -> None:
    v = judge_run(run(checkpoints_restored=0))
    assert v["valid"] is False and v["passed"] is False
    assert "restore" in v["why_not_valid"]


def test_a_run_where_the_kill_never_happened_does_not_count() -> None:
    v = judge_run(run(kill_happened=False))
    assert v["valid"] is False and v["passed"] is False


def test_a_job_that_did_not_finish_does_not_pass() -> None:
    v = judge_run(run(job_state="FAILED"))
    assert v["passed"] is False


@pytest.mark.parametrize(
    "overrides",
    [
        {"exactly_once": eo(duplicates=1)},
        {"exactly_once": eo(missing=1)},
        {"exactly_once": eo(unexpected=1)},
        {"vs_baseline": vs_baseline(equal=9)},
        {"vs_baseline": vs_baseline(missing=1)},
        {"vs_baseline": vs_baseline(extra=1)},
    ],
)
def test_an_eos_run_fails_on_any_duplicate_loss_or_wrong_value(overrides: dict) -> None:
    v = judge_run(run(**overrides))
    assert v["valid"] is True and v["passed"] is False


def test_an_alo_run_may_have_duplicates_but_not_loss_or_wrong_values() -> None:
    ok = judge_run(
        run(
            mode="alo",
            exactly_once=eo(duplicates=40),
            vs_baseline=vs_baseline(dup_rows=40),
        )
    )
    assert ok["passed"] is True and ok["duplicates_recorded"] == 40
    lost = judge_run(run(mode="alo", exactly_once=eo(missing=1, duplicates=40)))
    assert lost["passed"] is False
    wrong = judge_run(run(mode="alo", vs_baseline=vs_baseline(equal=9, dup_rows=40)))
    assert wrong["passed"] is False


def test_an_alo_duplicate_with_a_different_value_fails() -> None:
    v = judge_run(
        run(
            mode="alo",
            exactly_once=eo(duplicates=2),
            vs_baseline=vs_baseline(conflicts=1, dup_rows=2),
        )
    )
    assert v["passed"] is False


# --- the verdict of the whole test -----------------------------------------------------------


def test_five_passing_eos_runs_pass_the_test() -> None:
    runs = [judge_run(run()) | {"mode": "eos"} for _ in range(5)]
    s = summarize(
        runs + [judge_run(run(mode="alo", exactly_once=eo(duplicates=9))) | {"mode": "alo"}],
        required_eos=5,
    )
    assert s["eos_runs"] == 5 and s["eos_passed"] == 5 and s["passed"] is True
    assert s["alo_duplicates_recorded"] == [9]


def test_four_of_five_is_a_failure() -> None:
    runs = [judge_run(run()) | {"mode": "eos"} for _ in range(4)]
    runs.append(judge_run(run(exactly_once=eo(duplicates=1))) | {"mode": "eos"})
    assert summarize(runs, required_eos=5)["passed"] is False


def test_fewer_runs_than_required_is_a_failure_not_a_pass() -> None:
    runs = [judge_run(run()) | {"mode": "eos"} for _ in range(3)]
    s = summarize(runs, required_eos=5)
    assert s["passed"] is False and s["eos_runs"] == 3


def test_an_invalid_run_does_not_count_towards_the_five() -> None:
    runs = [judge_run(run()) | {"mode": "eos"} for _ in range(4)]
    runs.append(judge_run(run(checkpoints_restored=0)) | {"mode": "eos"})
    s = summarize(runs, required_eos=5)
    assert s["passed"] is False and s["eos_valid"] == 4
