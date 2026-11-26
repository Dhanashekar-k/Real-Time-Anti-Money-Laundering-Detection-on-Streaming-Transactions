"""M06 §3: the Claude client, prices and the three retry policies, against a FAKE transport.

No network, no key, no money: every reply below is built here. What is pinned: where the key comes
from, what a request carries (structured output, cache control on the system block, one explicit
effort, no temperature or thinking setting), how cost comes from `config/prices.yaml`, how
refusals and truncation are recorded, and what each policy does between attempts with the real
validator.
"""

from __future__ import annotations

import copy
import json
import re
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from services.agent import client, prompt
from services.agent.models import CaseDraft, Edge, Evidence, Finding, Node

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
HAIKU, SONNET = "claude-haiku-5-5", "claude-sonnet-5-5"


# ---- fixtures ----------------------------------------------------------------------------------


def make_evidence() -> Evidence:
    def edge(tx_id, cents, alerted):
        return Edge(
            tx_id=tx_id, event_ts_ms=1_662_598_800_000 + tx_id, sender="ACCT-1", receiver="ACCT-2",
            amount_usd_cents=cents, payment_currency="USD", receiving_currency="USD",
            payment_format="WIRE", alerted=alerted,
        )  # fmt: skip

    return Evidence(
        as_of_tx_id=4411,
        as_of_ts_ms=1_662_598_800_000 + 4411,
        nodes=[
            Node(account="ACCT-1", bank="BANK-1", hop=0),
            Node(account="ACCT-2", bank="BANK-1", hop=0),
        ],
        edges=[edge(4410, 121055, False), edge(4411, 98760, True)],
    )


def draft_json(kind: str) -> str:
    if kind == "pass":  # NONE_EVIDENT with no findings is valid against any evidence
        d = CaseDraft(
            summary="No typology is evident in the evidence shown.",
            pattern_type="NONE_EVIDENT",
            pattern_rationale="The transfers do not form a recognisable structure.",
            findings=[],
            open_questions=[],
            evidence_limitations="Window limited to the 72h before the alert.",
        )
    else:  # an account that is not in the evidence: rule 4
        d = CaseDraft(
            summary="ACCT-1 sent funds onwards.",
            pattern_type="FAN_OUT",
            pattern_rationale="One account pays others.",
            findings=[
                Finding(
                    statement="ACCT-1 paid ACCT-99.",
                    tx_ids=[4410],
                    accounts=["ACCT-1", "ACCT-99"],
                    amounts_usd=[],
                )
            ],
            open_questions=[],
            evidence_limitations="None.",
        )
    return d.model_dump_json()


def reply(text="", *, stop="end_turn", inp=1000, out=200, read=0, write=0, blocks=None):
    content = blocks if blocks is not None else [SimpleNamespace(type="text", text=text)]
    usage = SimpleNamespace(
        input_tokens=inp, output_tokens=out, cache_read_input_tokens=read,
        cache_creation_input_tokens=write, cache_creation=None,
    )  # fmt: skip
    return SimpleNamespace(content=content, stop_reason=stop, usage=usage, _request_id="req_x")


class FakeTransport:
    def __init__(self, *replies):
        self.replies, self.requests = list(replies), []

    def create(self, request):
        self.requests.append(copy.deepcopy(request))
        return self.replies.pop(0)


def ctx() -> client.CaseContext:
    return client.CaseContext(system="SYSTEM", user="USER", evidence=make_evidence())


def cfg() -> client.AgentConfig:
    return client.AgentConfig.default()


def prices() -> client.Prices:
    return client.load_prices()


def run(policy, *replies):
    t = FakeTransport(*replies)
    return policy(t, ctx(), prices(), cfg()), t


# ---- the key -----------------------------------------------------------------------------------


def test_the_key_is_read_from_the_aml_variable_only():
    assert client.api_key_from_env({"AML_ANTHROPIC_API_KEY": "k1"}) == "k1"
    with pytest.raises(client.MissingApiKey):
        client.api_key_from_env({"ANTHROPIC_API_KEY": "would-change-claude-codes-billing"})
    with pytest.raises(client.MissingApiKey):
        client.api_key_from_env({"AML_ANTHROPIC_API_KEY": ""})


def test_no_agent_source_file_mentions_the_unprefixed_variable():
    for path in (ROOT / "services" / "agent").glob("*.py"):
        assert not re.search(r"(?<!AML_)ANTHROPIC_API_KEY", path.read_text()), path.name


def test_the_real_transport_passes_the_key_explicitly(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "from-the-environment")
    transport = client.AnthropicTransport(api_key="explicit")
    assert transport._client.api_key == "explicit"


# ---- the request -------------------------------------------------------------------------------


def request(**over):
    args = dict(
        model=HAIKU, system="SYSTEM", messages=[{"role": "user", "content": "USER"}], cfg=cfg()
    )
    return client.build_request(**{**args, **over})


def test_the_request_asks_for_the_contract_schema_as_structured_output():
    schema = json.loads((ROOT / "contracts" / "agent_output.schema.json").read_text())
    assert request()["output_config"]["format"] == {"type": "json_schema", "schema": schema}


def test_the_system_block_carries_cache_control_and_the_text():
    system = request()["system"]
    assert system == [{"type": "text", "text": "SYSTEM", "cache_control": {"type": "ephemeral"}}]


def test_a_one_hour_cache_is_a_config_choice():
    one_hour = client.AgentConfig.default().replace(cache_ttl="1h")
    assert request(cfg=one_hour)["system"][0]["cache_control"] == {"type": "ephemeral", "ttl": "1h"}


def test_one_explicit_effort_and_no_temperature_thinking_tools_or_fallbacks():
    r = request()
    assert r["output_config"]["effort"] == "low" and r["max_tokens"] == cfg().max_tokens
    for forbidden in (
        "temperature",
        "top_p",
        "top_k",
        "thinking",
        "tools",
        "tool_choice",
        "fallbacks",
    ):
        assert forbidden not in r


def test_the_config_file_has_the_agreed_defaults():
    c = cfg()
    assert c.enabled is False  # the worker claims nothing until the owner switches it on
    assert c.effort == "low" and c.policy == "sonnet_only" and c.workers == 4  # D66
    assert c.models == {"haiku": HAIKU, "sonnet": SONNET, "opus": "claude-opus-5-5"}
    assert (c.max_attempts, c.stale_after_s) == (3, 300)


# ---- prices and cost ---------------------------------------------------------------------------


def test_the_prices_file_holds_the_decided_prices():
    p = prices()
    assert p.rates("claude-haiku-5-5")["input"] == Decimal("0.10")
    assert p.rates("claude-sonnet-5-5")["output"] == Decimal("10")
    assert p.rates("claude-opus-5-5")["cache_read"] == Decimal("0.20")


def usage(inp, out, read=0, write=0):
    return SimpleNamespace(
        input_tokens=inp, output_tokens=out, cache_read_input_tokens=read,
        cache_creation_input_tokens=write, cache_creation=None,
    )  # fmt: skip


def test_cost_is_tokens_times_the_file_prices_per_million():
    assert prices().cost(HAIKU, usage(1000, 200)) == Decimal("0.000200")
    # 1000*2 + 5000*0.10 + 2000*2.50 + 100*10 = 8500 per million
    assert prices().cost(SONNET, usage(1000, 100, read=5000, write=2000)) == Decimal("0.008500")


def test_the_batch_rate_is_half():
    assert prices().cost(SONNET, usage(1000, 100, 5000, 2000), batch=True) == Decimal("0.004250")


def test_haiku_over_100k_prompt_tokens_uses_its_higher_tier():
    # 50k*0.50 + 100k*0.05 + 1000*2.50 = 32500 per million; the prompt counts cache reads too
    assert prices().cost(HAIKU, usage(50_000, 1000, read=100_000)) == Decimal("0.032500")


def test_an_hour_cache_write_is_priced_from_the_ttl_breakdown_when_present():
    u = usage(0, 0, write=1000)
    u.cache_creation = SimpleNamespace(ephemeral_5m_input_tokens=0, ephemeral_1h_input_tokens=1000)
    assert prices().cost(SONNET, u) == Decimal("0.004000")  # 1000 * $4 per million


def test_an_unknown_model_has_no_price_and_is_an_error_not_zero():
    with pytest.raises(KeyError):
        prices().cost("claude-unknown", usage(1, 1))


def test_no_price_is_written_in_the_client_code():
    text = (ROOT / "services" / "agent" / "client.py").read_text()
    for number in ("0.125", "0.625", "2.50", "0.05"):
        assert number not in text


# ---- one attempt -------------------------------------------------------------------------------


def test_a_valid_draft_is_parsed_validated_costed_and_its_stop_reason_recorded():
    result, t = run(client.single_haiku_retry, reply(draft_json("pass"), inp=2000, out=300))
    a = result.attempts[0]
    assert (a.attempt, a.model, a.status, a.stop_reason) == (1, HAIKU, "pass", "end_turn")
    assert a.draft.pattern_type == "NONE_EVIDENT" and a.errors == []
    assert (a.input_tokens, a.output_tokens, a.cache_read_tokens) == (2000, 300, 0)
    assert a.cost_usd == prices().cost(HAIKU, usage(2000, 300)) and a.latency_ms >= 0
    assert a.request_id == "req_x"


def test_the_validators_errors_are_recorded_as_json_ready_dicts():
    result, _ = run(client.single_haiku_retry, reply(draft_json("fail")), reply(draft_json("pass")))
    first = result.attempts[0]
    assert first.status == "fail"
    assert first.errors[0]["rule"] == 4 and "ACCT-99" in first.errors[0]["message"]
    json.dumps(first.errors)


def test_text_after_thinking_blocks_is_the_draft():
    blocks = [
        SimpleNamespace(type="thinking", thinking=""),
        SimpleNamespace(type="text", text=draft_json("pass")),
    ]
    result, _ = run(client.single_haiku_retry, reply(blocks=blocks))
    assert result.attempts[0].status == "pass"


@pytest.mark.parametrize("stop", ["refusal", "max_tokens"])
def test_a_refusal_or_truncation_is_an_error_with_its_own_stop_reason_and_no_retry(stop):
    result, t = run(client.single_haiku_retry, reply('{"summary": "cut', stop=stop))
    a = result.attempts[0]
    assert (a.status, a.stop_reason, a.draft) == ("error", stop, None)
    assert a.errors[0]["code"] == f"stop_reason_{stop}"
    assert len(t.requests) == 1  # a retry would refuse or truncate again
    assert (result.final_status, result.final_draft) == ("needs_review", None)


def test_text_that_is_not_a_draft_is_a_schema_error():
    result, _ = run(client.single_haiku_retry, reply('{"summary": 1}'))
    assert (result.attempts[0].status, result.attempts[0].errors[0]["code"]) == (
        "error",
        "schema_invalid",
    )


# ---- the policies ------------------------------------------------------------------------------


def test_single_haiku_retry_retries_once_on_haiku_with_the_error_list_appended():
    result, t = run(client.single_haiku_retry, reply(draft_json("fail")), reply(draft_json("pass")))
    assert [r["model"] for r in t.requests] == [HAIKU, HAIKU]
    msgs = t.requests[1]["messages"]
    assert [m["role"] for m in msgs] == ["user", "assistant", "user"]
    assert msgs[0]["content"] == "USER" and msgs[1]["content"] == draft_json("fail")
    assert "account ACCT-99 cited in finding 1 is not in the evidence" in msgs[2]["content"]
    assert (result.final_status, result.reached_sonnet) == ("pass", False)
    assert [a.attempt for a in result.attempts] == [1, 2]


def test_a_draft_that_passes_first_time_makes_exactly_one_call():
    for policy in (client.single_haiku_retry, client.sonnet_only, client.cascade):
        result, t = run(policy, reply(draft_json("pass")))
        assert len(t.requests) == 1 and result.final_status == "pass"


def test_two_failures_end_as_needs_review_and_never_a_third_call():
    for policy in (client.single_haiku_retry, client.sonnet_only, client.cascade):
        result, t = run(policy, reply(draft_json("fail")), reply(draft_json("fail")))
        assert len(t.requests) == 2
        assert (result.final_status, result.final_draft) == ("needs_review", None)


def test_sonnet_only_uses_sonnet_for_the_attempt_and_its_retry():
    result, t = run(client.sonnet_only, reply(draft_json("fail")), reply(draft_json("pass")))
    assert [r["model"] for r in t.requests] == [SONNET, SONNET]
    assert result.final_status == "pass" and result.reached_sonnet


def test_the_cascade_escalates_to_sonnet_with_the_error_list_after_a_haiku_failure():
    result, t = run(client.cascade, reply(draft_json("fail")), reply(draft_json("pass")))
    assert [r["model"] for r in t.requests] == [HAIKU, SONNET]
    assert "ACCT-99" in t.requests[1]["messages"][2]["content"]
    assert [a.model for a in result.attempts] == [HAIKU, SONNET]
    assert (result.final_status, result.reached_sonnet) == ("pass", True)


def test_the_cascade_does_not_escalate_when_haiku_passes():
    result, t = run(client.cascade, reply(draft_json("pass")))
    assert [r["model"] for r in t.requests] == [HAIKU] and not result.reached_sonnet


def test_every_request_of_a_run_carries_the_same_effort_and_system_block():
    _, t = run(client.cascade, reply(draft_json("fail")), reply(draft_json("pass")))
    assert len({r["output_config"]["effort"] for r in t.requests}) == 1
    assert t.requests[0]["system"] == t.requests[1]["system"]


def test_the_total_cost_is_the_sum_of_the_attempts():
    result, _ = run(
        client.cascade,
        reply(draft_json("fail"), inp=1000, out=200),
        reply(draft_json("pass"), inp=1500, out=250),
    )
    assert result.cost_usd == sum(a.cost_usd for a in result.attempts) > 0


def test_the_policies_are_named_in_one_registry():
    assert set(client.POLICIES) == {"single_haiku_retry", "sonnet_only", "cascade"}
    assert client.POLICIES["cascade"] is client.cascade


def test_the_rendered_system_text_is_what_a_real_request_would_carry():
    r = client.build_request(
        model=HAIKU,
        system=prompt.system_text(),
        messages=[{"role": "user", "content": "U"}],
        cfg=cfg(),
    )
    assert r["system"][0]["text"] == prompt.system_text()
