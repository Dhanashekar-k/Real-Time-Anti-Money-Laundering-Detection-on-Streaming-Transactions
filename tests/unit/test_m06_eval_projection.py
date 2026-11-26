"""The M06 eval cost projection, refreshed from the smoke's measured tokens."""

from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

import pytest

from eval import m06_eval_projection as proj
from services.agent import client

pytestmark = pytest.mark.unit

HAIKU, SONNET = "claude-haiku-5-5", "claude-sonnet-5-5"


def usage(inp, out, read=0, write=0):
    return SimpleNamespace(
        input_tokens=inp, output_tokens=out, cache_read_input_tokens=read,
        cache_creation_input_tokens=write, cache_creation=None,
    )  # fmt: skip


def calls(config, fails=1):
    return [
        {
            "config": config, "validator": "fail" if i < fails else "pass",
            "input_tokens": 1000 + i * 100, "output_tokens": 500 + i * 100,
            "cache_read_tokens": 0 if i == 0 else 2000,
            "cache_creation_tokens": 2000 if i == 0 else 0,
            "user_chars": 1500 + i * 150, "stop_reason": "end_turn",
        }
        for i in range(5)
    ]  # fmt: skip


SMOKE = {"calls": calls("haiku_low") + calls("haiku_medium", 0) + calls("sonnet_low")}


def test_the_measured_figures_of_a_config():
    m = proj.measured(SMOKE["calls"], "haiku_low")
    assert (m.calls, m.mean_input, m.mean_output, m.max_output) == (5, 1200, 700, 900)
    assert m.prefix == 2000 and m.fail_share == Decimal("0.2")


def test_a_call_cost_is_the_price_file_applied_to_the_tokens():
    p = client.load_prices()
    got = proj.call_cost(p, HAIKU, 1200, 700, 2000, cache="read", batch=False)
    assert got == p.cost(HAIKU, usage(1200, 700, read=2000))
    got = proj.call_cost(p, HAIKU, 1200, 700, 2000, cache="write", batch=True)
    assert got == p.cost(HAIKU, usage(1200, 700, write=2000), batch=True)


def test_a_retry_pays_for_the_first_reply_and_the_error_list_as_input():
    p = client.load_prices()
    got = proj.retry_cost(p, SONNET, 1200, 700, 2000, cache="read", batch=False)
    assert got == p.cost(SONNET, usage(1200 + 700 + proj.ERROR_LIST_TOKENS, 700, read=2000))


def test_the_low_total_is_below_the_high_one_and_both_are_the_sum_of_their_lines():
    doc = proj.project(client.load_prices(), SMOKE, client.AgentConfig.default().models)
    low, high = (Decimal(doc["scenarios"][k]["total_usd"]) for k in ("low", "high"))
    assert 0 < low < high
    for s in doc["scenarios"].values():
        assert sum(Decimal(v["usd"]) for v in s["lines"].values()) == Decimal(s["total_usd"])


def test_the_medium_break_even_is_the_extra_cost_over_the_escalation_cost():
    doc = proj.project(client.load_prices(), SMOKE, client.AgentConfig.default().models)
    b = doc["haiku_medium_break_even"]
    want = Decimal(b["extra_usd_per_case"]) / Decimal(b["sonnet_retry_usd"])
    assert Decimal(b["escalation_share_drop_needed"]) == want.quantize(Decimal("0.0001"))
