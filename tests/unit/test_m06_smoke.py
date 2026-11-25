"""The M06 smoke harness against a FAKE transport: nothing here has a key, a network or a price tag.

What is pinned: the smoke picks one case per wanted label deterministically, every config sends its
own model and effort, every call is recorded with tokens, latency, cost, stop reason and the
validator outcome, and a spending budget stops the run before the call that would exceed it.
"""

from __future__ import annotations

import json
from decimal import Decimal
from types import SimpleNamespace

import pytest

from eval import m06_smoke as smoke
from services.agent import client
from services.agent.models import CaseDraft, Edge, Evidence, Node

pytestmark = pytest.mark.unit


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
    def __init__(self, thinking: bool = False) -> None:
        self.requests: list[dict] = []
        self.thinking = thinking

    def create(self, request):
        self.requests.append(request)
        blocks = [SimpleNamespace(type="text", text=PASSING)]
        if self.thinking:
            blocks.insert(0, SimpleNamespace(type="thinking", thinking="hmm " * 10))
        usage = SimpleNamespace(
            input_tokens=3000, output_tokens=400, cache_read_input_tokens=0,
            cache_creation_input_tokens=0, cache_creation=None,
        )  # fmt: skip
        return SimpleNamespace(content=blocks, stop_reason="end_turn", usage=usage)


def contexts(ids):
    return {i: client.CaseContext(system="SYS", user=f"USER {i}", evidence=evidence()) for i in ids}


def test_pick_cases_takes_one_per_label_with_the_right_kind_and_is_seeded():
    cases = (
        [{"case_id": i, "kind": "clean", "label": "CYCLE"} for i in range(10)]
        + [{"case_id": 100 + i, "kind": "clean", "label": "FAN-OUT"} for i in range(10)]
        + [{"case_id": 200 + i, "kind": "false_positive", "label": "NONE"} for i in range(10)]
        + [{"case_id": 300, "kind": "mixed", "label": "CYCLE"}]
    )
    a = smoke.pick_cases(cases, ["CYCLE", "FAN-OUT", "NONE"], seed=0)
    assert a == smoke.pick_cases(cases, ["CYCLE", "FAN-OUT", "NONE"], seed=0)
    assert len(a) == 3 and 300 not in a
    kinds = {c["case_id"]: c["kind"] for c in cases}
    assert [kinds[i] for i in a] == ["clean", "clean", "false_positive"]


def test_every_config_sends_its_own_model_and_effort_and_every_call_is_recorded():
    fake = Fake()
    cfg = client.AgentConfig.default()
    rows = smoke.run_calls(
        fake, client.load_prices(), cfg, smoke.CONFIGS, contexts([1, 2]), [1, 2], max_usd=Decimal(1)
    )
    assert len(rows) == len(smoke.CONFIGS) * 2
    sent = [(r["model"], r["output_config"]["effort"]) for r in fake.requests]
    want = [(cfg.models[c.model_key], c.effort) for c in smoke.CONFIGS for _ in (1, 2)]
    assert sent == want
    r = rows[0]
    assert (r["input_tokens"], r["output_tokens"], r["stop_reason"]) == (3000, 400, "end_turn")
    assert r["validator"] == "pass" and r["errors"] == [] and r["latency_ms"] >= 0
    assert Decimal(r["cost_usd"]) > 0 and r["draft"]["pattern_type"] == "NONE_EVIDENT"


def test_thinking_blocks_are_counted_in_the_row():
    rows = smoke.run_calls(
        Fake(thinking=True), client.load_prices(), client.AgentConfig.default(),
        smoke.CONFIGS[:1], contexts([1]), [1], max_usd=Decimal(1),
    )  # fmt: skip
    assert rows[0]["blocks"] == ["thinking", "text"] and rows[0]["thinking_chars"] == 40


def test_the_budget_stops_the_run_before_the_call_that_would_exceed_it():
    fake = Fake()
    with pytest.raises(smoke.BudgetExceeded) as stopped:
        smoke.run_calls(
            fake, client.load_prices(), client.AgentConfig.default(),
            smoke.CONFIGS, contexts([1, 2, 3]), [1, 2, 3], max_usd=Decimal("0.0001"),
        )  # fmt: skip
    assert len(fake.requests) == 1  # the first call is made, the second is refused
    assert len(stopped.value.rows) == 1


def test_main_refuses_to_call_the_api_without_spend(capsys):
    assert smoke.main(["--ds", "hi_small"]) == 2
    assert "--spend" in capsys.readouterr().out
