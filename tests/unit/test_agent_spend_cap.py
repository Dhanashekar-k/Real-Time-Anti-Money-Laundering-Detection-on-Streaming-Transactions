"""The worker's dollar ceiling (`--max-usd`, the demo's DEMO_LLM=1): no job is claimed past it."""

from decimal import Decimal
from types import SimpleNamespace

import pytest

from services.agent import worker

pytestmark = pytest.mark.unit


def test_the_cap_is_reached_by_summing_attempt_costs() -> None:
    cap = worker.SpendCap(Decimal("0.05"))
    assert not cap.exhausted()
    cap.add(Decimal("0.02"))
    cap.add(Decimal("0.02"))
    assert not cap.exhausted() and cap.spent == Decimal("0.04")
    cap.add(Decimal("0.01"))
    assert cap.exhausted()


def test_an_exhausted_cap_claims_no_job_and_touches_no_database() -> None:
    cap = worker.SpendCap(Decimal("0.00"))  # exhausted from the start
    # `pool` would raise if the worker so much as looked at the database
    deps = SimpleNamespace(pool=None, cap=cap, cfg=None)
    assert worker.work_once(deps, "w0") is False  # type: ignore[arg-type]


def test_a_cap_that_counts_what_is_stored_starts_there() -> None:
    """M14: a restarted Pod must not get a fresh $0.50 (the session's cap is on the database)."""
    cap = worker.SpendCap(Decimal("0.50"), Decimal("0.50"))
    assert cap.exhausted()
    assert not worker.SpendCap(Decimal("0.50"), Decimal("0.49")).exhausted()


def test_stored_spend_sums_every_attempt_row() -> None:
    class Conn:
        def execute(self, sql: str) -> "Conn":
            assert "SUM(cost_usd)" in sql and "case_drafts" in sql
            return self

        def fetchone(self) -> tuple[Decimal]:
            return (Decimal("0.123456"),)

    assert worker.stored_spend(Conn()) == Decimal("0.123456")
