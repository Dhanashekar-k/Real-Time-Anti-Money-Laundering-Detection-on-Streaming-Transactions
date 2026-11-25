"""M04: a gate must not pass on a counter nobody could read (parity and restart).

Before the metric reader was fixed, 0 of 969 samples parsed and `parity.json` still said passed:
the gate only looked at `if value:`, and None is falsy. These tests pin the strict behaviour.
"""

import importlib.util
from pathlib import Path

import pytest

from eval.m04_parity import COUNTER_NAMES, counter_failures
from ops import bounded_run

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
GOOD = {"late_legs": 0, "orphan_halves": 0, "duplicates_dropped": 0}


def load_run_parity():  # tests/parity is not a package
    spec = importlib.util.spec_from_file_location("run_parity", ROOT / "tests/parity/run_parity.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def job_run(counters: dict | None, late_messages: int = 0) -> dict:
    return {
        "job_state": "FINISHED",
        "tx_late_messages": late_messages,
        "metrics": {"counters": counters},
    }


def test_the_counter_names_are_the_ones_the_poller_reads() -> None:
    assert COUNTER_NAMES == bounded_run.COUNTERS


def test_three_readable_zeros_are_fine() -> None:
    assert counter_failures(GOOD) == []


@pytest.mark.parametrize("name", COUNTER_NAMES)
def test_any_single_null_counter_fails(name: str) -> None:
    why = counter_failures({**GOOD, name: None})
    assert len(why) == 1 and name in why[0] and "unreadable" in why[0]


def test_a_missing_or_empty_counter_dict_fails_for_all_three() -> None:
    assert len(counter_failures({})) == 3
    assert len(counter_failures(None)) == 3


def test_late_and_orphans_must_be_zero_but_dropped_duplicates_may_not_be() -> None:
    assert counter_failures({**GOOD, "duplicates_dropped": 7}) == []
    assert "late_legs = 2 (must be 0)" in counter_failures({**GOOD, "late_legs": 2})
    assert "orphan_halves = 1 (must be 0)" in counter_failures({**GOOD, "orphan_halves": 1})


def test_with_zero_empty_only_readability_is_checked() -> None:
    assert counter_failures({**GOOD, "late_legs": 5}, zero=()) == []
    assert counter_failures({**GOOD, "late_legs": None}, zero=())


def test_the_parity_gate_passes_only_with_three_readable_counters() -> None:
    gate = load_run_parity().gate
    comparison = {"passed": True}
    assert gate(job_run(GOOD), comparison) == []
    assert gate(job_run({**GOOD, "orphan_halves": None}), comparison)  # was a silent pass
    assert gate(job_run({k: None for k in GOOD}), comparison)
    assert gate(job_run({**GOOD, "late_legs": 1}), comparison)
    assert gate(job_run(GOOD, late_messages=3), comparison)
