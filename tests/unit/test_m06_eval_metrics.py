"""The M06 eval metrics (v2.5, D30, D65, D66), on hand-built drafts and evidence.

Every expected number below is counted by hand from the fixture.
"""

from __future__ import annotations

import pytest

from eval import m06_eval_metrics as metrics
from services.agent.models import CaseDraft, Edge, Evidence, Finding, Node
from services.agent.timefmt import format_ts

pytestmark = pytest.mark.unit

TS = 1_662_598_800_000
STAMP = format_ts(TS)  # "YYYY-MM-DD HH:MM"
DATE, TIME = STAMP.split()


def evidence() -> Evidence:
    def edge(tx_id, cents):
        return Edge(
            tx_id=tx_id, event_ts_ms=TS, sender="ACCT-1", receiver="ACCT-2",
            amount_usd_cents=cents, payment_currency="USD", receiving_currency="USD",
            payment_format="WIRE", alerted=tx_id == 101,
        )  # fmt: skip

    return Evidence(
        as_of_tx_id=101,
        as_of_ts_ms=TS,
        nodes=[
            Node(account="ACCT-1", bank="BANK-1", hop=0),
            Node(account="ACCT-2", bank="BANK-1", hop=0),
        ],
        edges=[edge(100, 5000), edge(101, 7550)],
        total_edges=2,
    )


def draft(summary="Funds moved.", findings=(), pattern="FAN_OUT", rationale="Structure.", **kw):
    return CaseDraft(
        summary=summary,
        pattern_type=pattern,
        pattern_rationale=rationale,
        findings=list(findings),
        open_questions=kw.get("open_questions", []),
        evidence_limitations=kw.get("limits", "None."),
    )


def finding(tx_ids=(100,), accounts=("ACCT-1",), amounts=(), statement="A transfer."):
    return Finding(
        statement=statement, tx_ids=list(tx_ids), accounts=list(accounts),
        amounts_usd=list(amounts),
    )  # fmt: skip


def test_cited_items_are_counted_and_the_absent_ones_found():
    d = draft(
        findings=[
            finding([100, 100, 999], ["ACCT-1", "ACCT-9"], [50.0, 75.5, 12.34]),
            finding([101], ["ACCT-2"], [75.5]),
        ]
    )
    got = metrics.cited(d, evidence())
    # tx: {100, 999} + {101}; accounts: {ACCT-1, ACCT-9} + {ACCT-2}; amounts: 3 + 1
    assert got["cited"] == {"tx": 3, "account": 3, "amount": 4}
    assert got["absent"] == {"tx": 1, "account": 1, "amount": 1}  # 999, ACCT-9, 12.34
    # 75.50 is in the evidence but on a tx the first finding does not cite
    assert got["misattributed_amounts"] == 1


def test_narrative_numbers_count_dates_times_and_numbers_but_not_aliases_or_phrases():
    d = draft(
        summary=f"ACCT-1 paid on {DATE} at {TIME} within the 72-hour window, tx 100.",
        rationale="A 2-hop view shows 3 transfers.",
        findings=[finding(statement="tx 999 and ACCT-7 on 1999-01-01.")],
    )
    got = metrics.narrative(d, evidence())
    # summary: date, time, 100 | rationale: 3 | statement: 999, 1999-01-01
    assert got == {"numbers": 6, "ungrounded": 3, "unknown_aliases": 1}


def test_open_questions_and_limitations_are_not_the_narrative():
    d = draft(open_questions=["Who are the 12345 payees?"], limits="Only 150 of 9000 edges.")
    assert metrics.narrative(d, evidence())["numbers"] == 0


def test_the_hallucination_block_rates():
    clean = draft(findings=[finding()])
    bad_entity = draft(findings=[finding([999], ["ACCT-1"])])
    bad_number = draft(summary="It happened 7 times.", findings=[finding()])
    block = metrics.hallucination(
        [(clean, evidence()), (bad_entity, evidence()), (bad_number, evidence()), (None, None)]
    )
    assert (block["calls"], block["drafts"], block["no_draft"]) == (4, 3, 1)
    per_draft = block["ungrounded_entity_per_draft"]
    assert (per_draft["k"], per_draft["n"]) == (1, 3) and len(per_draft["wilson95"]) == 2
    claim, number = block["ungrounded_entity_per_claim"], block["ungrounded_number_per_number"]
    assert (claim["k"], claim["n"]) == (1, 6)
    assert (number["k"], number["n"]) == (1, 1)
    assert block["ungrounded_number_per_draft"]["k"] == 1


def row(truth, predicted, **kw):
    return {"truth": truth, "predicted": predicted, **kw}


WEIGHTS = {"FAN_OUT": 1, "CYCLE": 3, "STACK": 6}


def test_accuracy_is_reported_per_type_as_macro_and_prevalence_weighted():
    rows = (
        [row("FAN_OUT", "FAN_OUT"), row("FAN_OUT", "FAN_OUT")]
        + [row("CYCLE", "CYCLE"), row("CYCLE", "STACK"), row("CYCLE", "NO_DRAFT"),
           row("CYCLE", "NONE_EVIDENT")]
    )  # fmt: skip
    got = metrics.accuracy(rows, WEIGHTS, seed=0, resamples=200)
    assert (got["overall"]["k"], got["overall"]["n"]) == (3, 6)
    assert got["by_type"]["CYCLE"]["rate"] == 0.25
    assert got["types_with_cases"] == ["CYCLE", "FAN_OUT"]  # STACK has none: left out, renormalised
    assert got["macro"] == pytest.approx((1.0 + 0.25) / 2)
    assert got["prevalence_weighted"] == pytest.approx((1 * 1.0 + 3 * 0.25) / 4)
    lo, hi = got["macro_bootstrap95"]
    assert 0 <= lo <= got["macro"] <= hi <= 1
    assert got == metrics.accuracy(rows, WEIGHTS, seed=0, resamples=200)


def test_accuracy_of_no_cases_is_reported_as_empty_not_zero():
    got = metrics.accuracy([], WEIGHTS, seed=0, resamples=10)
    assert got["overall"]["n"] == 0 and got["macro"] is None and got["prevalence_weighted"] is None


def test_the_confusion_matrix_counts_truth_by_prediction():
    rows = [row("CYCLE", "STACK"), row("CYCLE", "STACK"), row("STACK", "STACK")]
    assert metrics.confusion(rows) == {"CYCLE": {"STACK": 2}, "STACK": {"STACK": 1}}


def test_unreadable_cases_split_into_decline_and_two_kinds_of_over_call():
    rows = [
        row("STACK", "NONE_EVIDENT"),
        row("STACK", "STACK"),
        row("STACK", "FAN_IN"),
        row("CYCLE", "STACK"),
        row("CYCLE", "NO_DRAFT"),
    ]
    got = metrics.unreadable(rows)
    assert got["n"] == 5
    assert got["none_evident"]["k"] == 1
    assert got["over_call_names_the_true_pattern"]["k"] == 1
    assert got["over_call_names_another"]["k"] == 2
    assert got["no_draft"] == 1


def test_the_false_pattern_rate_is_over_all_false_positive_cases():
    rows = [row("NONE_EVIDENT", p) for p in ("STACK", "RANDOM", "NONE_EVIDENT", "NO_DRAFT")]
    got = metrics.false_pattern(rows)
    assert (got["rate"]["k"], got["rate"]["n"]) == (2, 4)  # RANDOM asserts a pattern
    assert got["no_draft"] == 1 and got["asserted"] == {"STACK": 1, "RANDOM": 1}
