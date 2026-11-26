"""The M06 prompt-tuning run (D65), against a FAKE transport: no key, no network, no money.

Pinned: which cases the tuning set takes (pre-registered), that both prompts see the same cases,
that the spend limit holds even with calls in flight, that a finished call is checkpointed and never
paid twice, and the arithmetic of the report (intervals, paired test, the freeze rule).
"""

from __future__ import annotations

import json
import threading
from decimal import Decimal
from types import SimpleNamespace

import pytest

from eval import m06_tuning as tuning
from eval import m06_tuning_report as report
from services.agent import client
from services.agent.models import CaseDraft, Edge, Evidence, Node

pytestmark = pytest.mark.unit


# ---- the tuning set ----------------------------------------------------------------------------


def truth_and_coverage():
    cases, cov = [], {}
    cid = 0
    for label, n_well in (("CYCLE", 12), ("FAN-IN", 30), ("STACK", 2), ("SCATTER-GATHER", 40)):
        for i in range(n_well + 3):
            cid += 1
            cases.append({"case_id": cid, "kind": "clean", "label": label})
            cov[cid] = "well_covered" if i < n_well else "unreadable"
    for _ in range(20):
        cid += 1
        cases.append({"case_id": cid, "kind": "false_positive", "label": "NONE"})
    return cases, cov


def test_the_tuning_set_is_round_robin_over_the_types_and_a_short_type_is_used_up():
    cases, cov = truth_and_coverage()
    well, fps = tuning.select_cases(cases, cov, exclude=set(), n_well=20, n_fp=15, seed=0)
    by_label = {}
    for c in cases:
        if c["case_id"] in well:
            by_label[c["label"]] = by_label.get(c["label"], 0) + 1
    assert by_label == {"CYCLE": 6, "FAN-IN": 6, "SCATTER-GATHER": 6, "STACK": 2}
    assert len(well) == 20 and all(cov[i] == "well_covered" for i in well)
    kinds = {c["case_id"]: c["kind"] for c in cases}
    assert len(fps) == 15 and all(kinds[i] == "false_positive" for i in fps)


def test_the_selection_is_deterministic_and_never_takes_an_excluded_case():
    cases, cov = truth_and_coverage()
    first = tuning.select_cases(cases, cov, exclude=set(), n_well=20, n_fp=15, seed=0)
    assert first == tuning.select_cases(cases, cov, exclude=set(), n_well=20, n_fp=15, seed=0)
    banned = {first[0][0], first[1][0]}
    well, fps = tuning.select_cases(cases, cov, exclude=banned, n_well=20, n_fp=15, seed=0)
    assert not banned & set(well + fps)


def test_too_few_cases_is_refused_rather_than_silently_shrunk():
    cases, cov = truth_and_coverage()
    with pytest.raises(SystemExit):
        tuning.select_cases(cases, cov, exclude=set(), n_well=500, n_fp=15, seed=0)


def test_the_plan_is_grouped_by_case_with_both_prompts_and_all_configs():
    plan = tuning.build_plan([1, 2], ["before", "after"], tuning.CONFIGS)
    assert len(plan) == 2 * 2 * 3
    assert [k[0] for k in plan] == [1] * 6 + [2] * 6  # a stopped run keeps whole pairs
    assert {(k[1], k[2]) for k in plan[:6]} == {
        (arm, c.label) for arm in ("before", "after") for c in tuning.CONFIGS
    }


# ---- the paid loop -----------------------------------------------------------------------------


def evidence() -> Evidence:
    return Evidence(
        as_of_tx_id=10,
        as_of_ts_ms=1_662_598_800_000,
        nodes=[
            Node(account="ACCT-1", bank="BANK-1", hop=0),
            Node(account="ACCT-2", bank="BANK-1", hop=0),
        ],
        edges=[
            Edge(
                tx_id=10, event_ts_ms=1_662_598_800_000, sender="ACCT-1", receiver="ACCT-2",
                amount_usd_cents=100, payment_currency="USD", receiving_currency="USD",
                payment_format="WIRE", alerted=True,
            )
        ],
        total_edges=1,
    )  # fmt: skip


PASSING = json.dumps(
    CaseDraft(
        summary="No typology is evident in the evidence shown.",
        pattern_type="NONE_EVIDENT",
        pattern_rationale="The transfers do not form a recognisable structure.",
        findings=[],
        open_questions=[],
        evidence_limitations="Window limited to the 72h before the alert.",
    ).model_dump(mode="json")
)


class Fake:
    def __init__(self, output_tokens: int = 400, fail_on: set[str] | None = None) -> None:
        self.requests: list[dict] = []
        self.output_tokens = output_tokens
        self.fail_on = fail_on or set()
        self._lock = threading.Lock()

    def create(self, request):
        with self._lock:
            self.requests.append(request)
        if request["messages"][0]["content"] in self.fail_on:
            raise ConnectionError("boom")
        usage = SimpleNamespace(
            input_tokens=3000, output_tokens=self.output_tokens, cache_read_input_tokens=0,
            cache_creation_input_tokens=0, cache_creation=None,
        )  # fmt: skip
        return SimpleNamespace(
            content=[SimpleNamespace(type="text", text=PASSING)],
            stop_reason="end_turn",
            usage=usage,
        )


def contexts(ids):
    return {
        (i, arm): client.CaseContext(system=f"SYS-{arm}", user=f"USER {i}", evidence=evidence())
        for i in ids
        for arm in ("before", "after")
    }


def run(fake, tmp_path, ids, max_usd="5", workers=4):
    return tuning.run_plan(
        fake,
        client.load_prices(),
        client.AgentConfig.default(),
        tuning.build_plan(ids, ["before", "after"], tuning.CONFIGS),
        contexts(ids),
        checkpoint=tmp_path / "calls.jsonl",
        max_usd=Decimal(max_usd),
        workers=workers,
    )


def test_each_call_sends_its_arms_prompt_and_its_configs_effort(tmp_path):
    fake = Fake()
    out = run(fake, tmp_path, [1], workers=1)
    assert [(r["arm"], r["config"]) for r in out.rows] == [
        (arm, c.label) for arm in ("before", "after") for c in tuning.CONFIGS
    ]
    sent = [(r["system"][0]["text"], r["output_config"]["effort"]) for r in fake.requests]
    assert sent == [(f"SYS-{arm}", c.effort) for arm in ("before", "after") for c in tuning.CONFIGS]
    assert out.stopped is None and out.failed == []


def test_a_finished_call_is_checkpointed_and_never_paid_twice(tmp_path):
    first = Fake()
    run(first, tmp_path, [1, 2])
    again = Fake()
    out = run(again, tmp_path, [1, 2, 3])
    assert len(first.requests) == 12 and len(again.requests) == 6
    assert len(out.rows) == 18


def test_a_failed_call_is_reported_not_recorded_so_a_rerun_makes_it(tmp_path):
    out = run(Fake(fail_on={"USER 2"}), tmp_path, [1, 2], workers=1)
    assert len(out.rows) == 6 and len(out.failed) == 5  # stops after 5 failures in a row
    assert "ConnectionError" in out.failed[0]["error"]
    assert len(run(Fake(), tmp_path, [1, 2]).rows) == 12


@pytest.mark.parametrize("workers", [1, 4])
def test_the_spend_limit_is_never_exceeded_even_with_calls_in_flight(tmp_path, workers):
    limit = Decimal("0.60")
    fake = Fake(output_tokens=8000)  # every reply as expensive as the cap allows
    out = run(fake, tmp_path, list(range(1, 40)), max_usd=str(limit), workers=workers)
    spent = sum(Decimal(r["cost_usd"]) for r in out.rows)
    assert out.stopped and 0 < spent <= limit
    assert len(fake.requests) == len(out.rows)


def test_the_worst_case_reservation_is_above_a_reply_that_uses_the_whole_cap():
    cfg, prices = client.AgentConfig.default(), client.load_prices()
    ctx = client.CaseContext(system="S" * 5000, user="U" * 14000, evidence=evidence())
    worst = tuning.worst_case_usd(prices, cfg.models["sonnet"], ctx, cfg)
    usage = SimpleNamespace(
        input_tokens=int(14000 / 1.45), output_tokens=cfg.max_tokens, cache_read_input_tokens=0,
        cache_creation_input_tokens=2900, cache_creation=None,
    )  # fmt: skip
    assert worst > prices.cost(cfg.models["sonnet"], usage)


# ---- the report --------------------------------------------------------------------------------


def test_the_wilson_interval_matches_the_textbook_values():
    lo, hi = report.wilson(5, 10)
    assert lo == pytest.approx(0.2366, abs=1e-4) and hi == pytest.approx(0.7634, abs=1e-4)
    assert report.wilson(0, 15)[0] == 0 and report.wilson(15, 15)[1] == 1
    assert report.wilson(0, 0) is None


def test_the_exact_mcnemar_p_value():
    assert report.mcnemar_exact(0, 5) == pytest.approx(0.0625)
    assert report.mcnemar_exact(3, 3) == 1.0
    assert report.mcnemar_exact(0, 0) == 1.0


def counts(correct, over):
    return {"correct": correct, "over_call": over}


@pytest.mark.parametrize(
    ("before", "after", "stops"),
    [
        (counts(10, 3), counts(14, 3), False),
        (counts(10, 3), counts(10, 4), False),  # one more false pattern of 15 is allowed
        (counts(10, 3), counts(14, 5), True),  # two more is not
        (counts(10, 3), counts(9, 0), True),  # fewer correct well-covered cases is not
    ],
)
def test_the_pre_registered_freeze_rule(before, after, stops):
    reasons = report.freeze_rule({"haiku_low": before}, {"haiku_low": after})
    assert bool(reasons) is stops


def test_an_arm_is_scored_on_the_first_attempt_label_whatever_the_validator_said():
    def call(case_id, kind, truth, got, validator="pass"):
        return {
            "case_id": case_id, "kind": kind, "truth_label": truth, "validator": validator,
            "draft": None if got is None else {"pattern_type": got},
        }  # fmt: skip

    s = report.score(
        [
            call(1, "clean", "CYCLE", "CYCLE", "fail"),  # correct, although the validator failed it
            call(2, "clean", "CYCLE", "STACK"),
            call(3, "clean", "FAN_IN", None, "error"),  # no draft counts as wrong
            call(4, "false_positive", "NONE_EVIDENT", "NONE_EVIDENT"),
            call(5, "false_positive", "NONE_EVIDENT", "RANDOM"),  # RANDOM is a pattern call
            call(6, "false_positive", "NONE_EVIDENT", None, "error"),
        ]
    )
    assert (s["well_covered"]["n"], s["well_covered"]["correct"]) == (3, 1)
    assert s["well_covered"]["by_type"]["CYCLE"] == {"n": 2, "correct": 1}
    assert s["well_covered"]["confusion"]["FAN_IN"] == {"NO_DRAFT": 1}
    fp = s["false_positive"]
    assert (fp["n"], fp["with_draft"], fp["over_call"]) == (3, 2, 1)
    assert fp["no_draft"] == 1 and fp["over_called_as"] == {"RANDOM": 1}
