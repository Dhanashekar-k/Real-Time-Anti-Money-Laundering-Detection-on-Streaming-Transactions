"""M06 eval ground truth of a case (D61): from the alerted transactions' labels and patterns.

Eval-only logic: it reads `is_laundering` and the pattern type, so it lives in `eval/` and must
never be imported by `services/`.

A case is clean (one pattern type among its alerted laundering transactions), mixed (more than
one: scored against the plurality type, in a separate bucket), tied (the top type is shared: no
usable label, excluded), unpatterned (alerted laundering, none in a pattern: not scored) or a
false positive (no alerted laundering transaction: the truth is "no pattern").
"""

from __future__ import annotations

import pytest

from eval import m06_case_truth as truth
from services.agent.models import PATTERN_TYPES

pytestmark = pytest.mark.unit

L, N = True, False  # is_laundering


def test_no_alerted_laundering_transaction_is_a_false_positive_with_no_pattern():
    t = truth.case_truth([(N, None), (N, "FAN-OUT")])  # a pattern line that is not laundering
    assert (t.kind, t.label) == ("false_positive", "NONE")


def test_one_pattern_type_is_a_clean_case_with_that_label():
    t = truth.case_truth([(L, "FAN-IN"), (L, "FAN-IN"), (N, None)])
    assert (t.kind, t.label, t.types) == ("clean", "FAN-IN", {"FAN-IN": 2})


def test_laundering_outside_any_pattern_does_not_change_a_clean_case():
    t = truth.case_truth([(L, "CYCLE"), (L, None)])
    assert (t.kind, t.label) == ("clean", "CYCLE")


def test_more_than_one_type_is_mixed_and_labelled_by_the_plurality_type():
    t = truth.case_truth([(L, "STACK"), (L, "STACK"), (L, "STACK"), (L, "RANDOM")])
    assert (t.kind, t.label) == ("mixed", "STACK")
    assert t.types == {"STACK": 3, "RANDOM": 1}


def test_a_shared_top_type_is_tied_and_has_no_label():
    t = truth.case_truth([(L, "STACK"), (L, "STACK"), (L, "RANDOM"), (L, "RANDOM")])
    assert (t.kind, t.label) == ("tied", "TIED")


def test_alerted_laundering_with_no_pattern_at_all_is_unpatterned():
    t = truth.case_truth([(L, None), (L, None)])
    assert (t.kind, t.label) == ("unpatterned", "UNPATTERNED")


def test_an_empty_case_is_refused():
    with pytest.raises(ValueError):
        truth.case_truth([])


def test_every_ibm_pattern_name_maps_to_a_schema_enum_value_and_none_to_none_evident():
    ibm = [
        "BIPARTITE", "CYCLE", "FAN-IN", "FAN-OUT", "GATHER-SCATTER", "RANDOM",
        "SCATTER-GATHER", "STACK",
    ]  # fmt: skip
    mapped = [truth.to_schema_name(n) for n in ibm]
    assert set(mapped) <= set(PATTERN_TYPES) and len(set(mapped)) == 8
    assert truth.to_schema_name("FAN-IN") == "FAN_IN"
    assert truth.to_schema_name("NONE") == "NONE_EVIDENT"
    with pytest.raises(KeyError):
        truth.to_schema_name("TIED")


def test_the_tail_starts_on_the_first_sparse_day():
    from datetime import date

    assert truth.is_tail(date(2022, 9, 11)) and not truth.is_tail(date(2022, 9, 10))
