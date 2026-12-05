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
