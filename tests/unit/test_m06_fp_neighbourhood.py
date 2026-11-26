"""Do the evidence edges of a FALSE-POSITIVE case hold laundering transactions anyway? Eval only."""

from __future__ import annotations

import pytest

from eval import m06_fp_neighbourhood as fp

pytestmark = pytest.mark.unit


def test_the_laundering_and_patterned_edges_of_one_case_are_counted():
    got = fp.count_edges([1, 2, 3, 4], laundering={2, 3, 9}, pattern_of={3: "STACK", 9: "CYCLE"})
    assert got == {"edges": 4, "laundering": 2, "patterned": 1, "pattern_types": ["STACK"]}


def test_the_split_of_over_calls_by_whether_the_evidence_held_laundering():
    rows = {1: {"laundering": 0}, 2: {"laundering": 3}, 3: {"laundering": 0}}
    called = {1: True, 2: True, 3: False}
    assert fp.split_over_calls(rows, called) == {
        "no_laundering_edge": {"cases": 2, "over_call": 1},
        "some_laundering_edge": {"cases": 1, "over_call": 1},
    }
