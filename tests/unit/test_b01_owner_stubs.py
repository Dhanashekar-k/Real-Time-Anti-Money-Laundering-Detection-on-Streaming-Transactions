"""The owner-only bodies of P2-B01: `predict_watermark_wait_ms` and `conservation`.

The bodies are the owner's (CLAUDE.md rule 4) and raise `NotImplementedError("owner")`. Every test
that needs a body is marked xfail with `raises=NotImplementedError`: it is "xfailed" while the body
is a stub, "xpassed" when the owner's body satisfies it, and a real FAILURE if an implemented body
gives a wrong answer (an AssertionError is not a NotImplementedError). The cases come from
`planning/v2/b01_cases.md`; the empty stubs in that file are skipped.
"""

import json
import re
from pathlib import Path
from typing import Any

import pytest

from ops import accounting, latency_model

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
CASES = ROOT / "planning" / "v2" / "b01_cases.md"
OWNER = pytest.mark.xfail(raises=NotImplementedError, reason="owner body not implemented")

_BLOCK = re.compile(r"^### (latency_model|conservation): (.+?)\n+```json\n(.*?)\n```", re.M | re.S)


def load_cases(kind: str) -> list[tuple[str, dict[str, Any]]]:
    if not CASES.exists():
        return []
    return [
        (name.strip(), json.loads(body))
        for k, name, body in _BLOCK.findall(CASES.read_text())
        if k == kind
    ]


def _filled(kind: str) -> list[Any]:
    out = []
    for name, case in load_cases(kind):
        mark = [] if case.get("inputs") else [pytest.mark.skip(reason="empty case stub")]
        out.append(pytest.param(case, id=name, marks=mark))
    return out


# --- the stubs are stubs ------------------------------------------------------------------------


def test_the_two_bodies_carry_the_owner_marker() -> None:
    """CLAUDE.md rule 4 finds the owner's code by this marker: it must not be lost."""
    for path in ("ops/latency_model.py", "ops/accounting.py"):
        assert "# OWNER: human" in (ROOT / path).read_text()


def test_the_cases_file_exists_and_every_case_block_parses() -> None:
    assert CASES.exists(), "planning/v2/b01_cases.md is the owner's input to these tests"
    for kind in ("latency_model", "conservation"):
        for _name, case in load_cases(kind):
            assert "inputs" in case


# --- PartitionAccount (not owner code: a record type) -------------------------------------------


def test_a_partition_account_serialises_to_the_accounting_json_shape() -> None:
    acc = accounting.PartitionAccount("tx.canonical->tx.features", 3, 10, {"scored": 9, "dlq": 1})
    assert acc.to_dict() == {
        "boundary": "tx.canonical->tx.features",
        "partition": 3,
        "in": 10,
        "out": {"scored": 9, "dlq": 1},
        "residual": 0,
    }


def test_a_partition_account_refuses_an_unknown_out_category() -> None:
    with pytest.raises(ValueError, match="unknown out categories"):
        accounting.PartitionAccount("b", 0, 1, {"vanished": 1})


def test_the_out_categories_are_the_packet_list() -> None:
    assert set(accounting.OUT_KEYS) == {
        "canonical", "scored", "dlq", "late", "dedup_dropped",
        "held_at_end", "in_flight_at_stop", "retry_pending",
    }  # fmt: skip


# --- owner bodies: xfail until implemented ------------------------------------------------------


@OWNER
def test_the_latency_model_returns_a_non_negative_float_for_a_well_formed_call() -> None:
    progress = [(1_000, 1_661_990_400_000), (2_000, 1_661_990_640_000)]
    got = latency_model.predict_watermark_wait_ms(1_661_990_400_000, progress, 120_000, 0.0, 1.0)
    assert isinstance(got, float) and got >= 0.0


@OWNER
def test_the_latency_model_is_pure() -> None:
    progress = [(1_000, 1_661_990_400_000), (2_000, 1_661_990_640_000)]
    args = (1_661_990_400_000, progress, 120_000, 0.0, 1.0)
    assert latency_model.predict_watermark_wait_ms(
        *args
    ) == latency_model.predict_watermark_wait_ms(*args)


@OWNER
@pytest.mark.parametrize("case", _filled("latency_model"))
def test_the_latency_model_matches_the_owners_cases(case: dict[str, Any]) -> None:
    i = case["inputs"]
    got = latency_model.predict_watermark_wait_ms(
        i["event_ts_ms"], [tuple(p) for p in i["partition_progress"]], i["B_ms"], i["g_ms"], i["v"]
    )
    assert got == pytest.approx(case["expected_ms"], abs=case.get("tolerance_ms", 0))


@OWNER
def test_conservation_gives_one_account_per_input_partition_in_order() -> None:
    offsets = {("tx.canonical->tx.features", 1): (0, 5), ("tx.canonical->tx.features", 0): (0, 3)}
    got = accounting.conservation(offsets, {}, {})
    assert [(a.boundary, a.partition) for a in got] == sorted(offsets)
    assert [a.in_ for a in got] == [3, 5]


@OWNER
@pytest.mark.parametrize("case", _filled("conservation"))
def test_conservation_matches_the_owners_cases(case: dict[str, Any]) -> None:
    i = case["inputs"]
    got = accounting.conservation(
        {(b, p): (lo, hi) for b, p, lo, hi in i["offsets"]},
        {(b, p): n for b, p, n in i["consumed"]},
        {(b, p): c for b, p, c in i["categories"]},
    )
    assert [a.to_dict() for a in got] == case["expected"]
