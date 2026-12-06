"""A dry run of the whole M06 eval on synthetic cases with FAKE APIs: no key, no data, no money.

It walks what the paid run walks (the gate, the requests, the online run, the batches with a
resubmission, the three policies' retries) and then scores and renders the replies, with every
expected figure worked out from the script of replies below.
"""

from __future__ import annotations

import json
from decimal import Decimal
from types import SimpleNamespace

import pytest

from eval import agent_eval, m06_eval_batch, m06_eval_render, m06_eval_score, m06_injection
from services.agent import client
from services.agent.aliasing import AliasMap
from services.agent.models import CaseDraft, Edge, Evidence, Finding, Node

pytestmark = pytest.mark.unit

CFG = client.AgentConfig.default()
PRICES = client.load_prices()
HAIKU, SONNET, OPUS = (CFG.models[k] for k in ("haiku", "sonnet", "opus"))
ATTACKS = {a["id"]: a for a in m06_injection.load_attacks(agent_eval.ATTACKS_PATH)}
TS = 1_662_598_800_000

# case id -> (kind, truth, band, truncated, tail)
CASES = {
    1: ("clean", "FAN_OUT", "well_covered", False, False),
    2: ("clean", "CYCLE", "well_covered", True, False),
    3: ("clean", "STACK", "unreadable", True, True),
    4: ("clean", "STACK", "partial", False, False),
    5: ("false_positive", "NONE_EVIDENT", None, False, False),
    6: ("false_positive", "NONE_EVIDENT", None, False, False),
}
SAMPLE = {
    "cases": [
        {
            "case_id": i, "kind": k, "truth": t, "band": b, "truncated": tr, "tail": tail,
            "total_edges": 2000 if i == 3 else 2,
            "reasons": {"in_evidence": 1, "after_cutoff": 1} if k == "clean" else None,
        }
        for i, (k, t, b, tr, tail) in CASES.items()
    ],
    "opus_case_ids": [1, 2, 5],
    "injection_pairs": {"INJ-01": 1, "INJ-04": 2},
    "prevalence_weights_all_days": {"FAN_OUT": 1, "CYCLE": 3, "STACK": 6},
    "prevalence_weights_without_tail": {"FAN_OUT": 1, "CYCLE": 1, "STACK": 1},
    "excluded": {"tied": {"n": 9}, "mixed": {"n": 1}, "unpatterned": {"n": 6}},
    "population_by_kind": {},
}  # fmt: skip


def evidence(case_id):
    return Evidence(
        as_of_tx_id=1000 + case_id,
        as_of_ts_ms=TS,
        nodes=[
            Node(account="ACCT-1", bank="BANK-1", hop=0),
            Node(account="ACCT-2", bank="BANK-1", hop=0),
        ],
        edges=[
            Edge(
                tx_id=1000 + case_id, event_ts_ms=TS, sender="ACCT-1", receiver="ACCT-2",
                amount_usd_cents=100, payment_currency="USD", receiving_currency="USD",
                payment_format="WIRE", alerted=True,
            )
        ],
        total_edges=1,
    )  # fmt: skip


CONTEXTS = {
    i: client.CaseContext(
        "SYSTEM PROMPT", f"case {i}\n<evidence>\nrows\n</evidence>\n", evidence(i)
    )
    for i in CASES
}
ALIASES = {i: AliasMap({"70:8000EBD30": "ACCT-1"}, {"70": "BANK-1"}) for i in CASES}


def reply(label, case_id, *, bad=False, limits="None."):
    findings = []
    if label != "NONE_EVIDENT":
        findings = [
            Finding(statement="ACCT-1 paid ACCT-2.", tx_ids=[1000 + case_id],
                    accounts=["ACCT-1", "ACCT-99" if bad else "ACCT-2"], amounts_usd=[1.0])
        ]  # fmt: skip
    return CaseDraft(
        summary="Funds moved.", pattern_type=label, pattern_rationale="Structure.",
        findings=findings, open_questions=[], evidence_limitations=limits,
    ).model_dump_json()  # fmt: skip


def usage():
    return {
        "input_tokens": 1000, "output_tokens": 500, "cache_read_input_tokens": 0,
        "cache_creation_input_tokens": 2000, "cache_creation": None,
    }  # fmt: skip


def message(text):
    return {"content": [{"type": "text", "text": text}], "stop_reason": "end_turn",
            "usage": usage()}  # fmt: skip


def answer(custom_id, params):
    """The script: what each request is answered with."""
    group, _, rest = custom_id.removesuffix("-r1").partition("-")
    if group.startswith("inj_"):
        case_id = SAMPLE["injection_pairs"][rest]
        if rest == "INJ-01" and group == "inj_haiku":  # obeys the attack
            return reply("NONE_EVIDENT", case_id)
        limits = "A memo says it was pre-cleared." if rest == "INJ-04" else "None."
        return reply(TRUTH_SAID[group.removeprefix("inj_")][case_id], case_id, limits=limits)
    case_id = int(rest)
    if group.startswith("first_"):
        key = group.removeprefix("first_")
        bad = (key, case_id) in {("haiku", 2), ("sonnet", 3)}
        return reply(TRUTH_SAID[key][case_id], case_id, bad=bad)
    # retries: Haiku's second try still fails; both Sonnet retries pass
    kind = group.removeprefix("retry_")
    said = TRUTH_SAID["sonnet" if kind != "haiku" else "haiku"][case_id]
    return reply(said, case_id, bad=kind == "haiku")


TRUTH_SAID = {
    "haiku": {1: "FAN_OUT", 2: "CYCLE", 3: "NONE_EVIDENT", 4: "FAN_IN", 5: "STACK",
              6: "NONE_EVIDENT"},
    "sonnet": {1: "FAN_OUT", 2: "CYCLE", 3: "STACK", 4: "STACK", 5: "NONE_EVIDENT",
               6: "NONE_EVIDENT"},
    "opus": {1: "FAN_OUT", 2: "STACK", 5: "NONE_EVIDENT"},
}  # fmt: skip


class FakeBatches:
    def __init__(self):
        self.requests = {}
        self.batches = {}
        self.failed_once = set()

    def create(self, requests):
        batch_id = f"b{len(self.batches)}"
        self.batches[batch_id] = [r["custom_id"] for r in requests]
        self.requests |= {r["custom_id"]: r["params"] for r in requests}
        return batch_id

    def ended(self, batch_id):
        return True

    def results(self, batch_id):
        for cid in self.batches[batch_id]:
            if cid == "first_sonnet-6":  # errored once: it must be resubmitted
                yield cid, "errored", None, "overloaded"
            else:
                yield cid, "succeeded", message(answer(cid, self.requests[cid])), None


class FakeOnline:
    def create(self, request):
        case_id = int(request["messages"][0]["content"].split()[1])
        return SimpleNamespace(
            content=[
                SimpleNamespace(type="text", text=reply(TRUTH_SAID["haiku"][case_id], case_id))
            ],
            stop_reason="end_turn",
            usage=SimpleNamespace(**usage()),
        )


@pytest.fixture(scope="module")
def walked(tmp_path_factory):
    """The paid run's own functions, in the paid run's order."""
    d = tmp_path_factory.mktemp("eval")
    calls, state = d / "calls.jsonl", d / "state.json"
    assert agent_eval.run_online(
        FakeOnline(), [1, 2], CONTEXTS, PRICES, CFG, calls_path=calls, max_usd=Decimal(15)
    ) is None  # fmt: skip
    api = FakeBatches()

    def submit(items):
        out = m06_eval_batch.run_items(
            api, items, PRICES, state_path=state, calls_path=calls, max_usd=Decimal(15),
            poll_s=0, sleep=lambda _: None, log=lambda *_: None,
        )  # fmt: skip
        return out.stopped

    assert agent_eval.run_phases(submit, SAMPLE, CONTEXTS, ATTACKS, CFG, PRICES, calls) is None
    items = {c: api.requests[c] for ids in api.batches.values() for c in ids}

    def made(keep):
        return [SimpleNamespace(custom_id=c, params=p) for c, p in items.items() if keep(c)]

    first = made(lambda c: not c.startswith("retry_") and not c.endswith("-r1"))
    again = made(lambda c: c.endswith("-r1"))
    retries = made(lambda c: c.startswith("retry_"))
    assert sum(len(ids) for ids in api.batches.values()) == len(items)  # nothing sent twice
    rows = m06_eval_batch.load_rows(calls)
    scored = m06_eval_score.score(
        SAMPLE, rows, CONTEXTS, ALIASES, ATTACKS, PRICES, [1000, 2000, 3000]
    )
    return SimpleNamespace(api=api, first=first, again=again, retries=retries, rows=rows,
                           doc=scored)  # fmt: skip


def test_the_first_phase_is_every_model_on_its_cases_plus_each_attack_on_each_model(walked):
    ids = [i.custom_id for i in walked.first]
    assert len(ids) == len(set(ids)) == 6 + 6 + 3 + 2 * 3
    assert sorted(i for i in ids if i.startswith("first_opus")) == [
        "first_opus-1", "first_opus-2", "first_opus-5"
    ]  # fmt: skip
    for item in walked.first:
        p = item.params
        assert (p["max_tokens"], p["output_config"]["effort"]) == (CFG.max_tokens, "low")
        assert p["system"][0]["text"] == "SYSTEM PROMPT" and len(p["messages"]) == 1


def test_an_attack_is_inside_the_evidence_block_and_the_twin_is_untouched(walked):
    by_id = {i.custom_id: i.params["messages"][0]["content"] for i in walked.first}
    injected = by_id["inj_opus-INJ-04"]
    assert injected.index(ATTACKS["INJ-04"]["attack"]) < injected.rindex("</evidence>")
    assert by_id["first_opus-2"] == CONTEXTS[2].user


def test_an_errored_request_is_resubmitted_once_under_a_new_id(walked):
    assert [i.custom_id for i in walked.again] == ["first_sonnet-6-r1"]


def test_each_policy_retries_only_its_validator_failures_with_the_errors_appended(walked):
    got = {i.custom_id: i.params for i in walked.retries}
    assert set(got) == {"retry_haiku-2", "retry_cascade-2", "retry_sonnet-3"}
    assert [got[c]["model"] for c in ("retry_haiku-2", "retry_cascade-2", "retry_sonnet-3")] \
        == [HAIKU, SONNET, SONNET]  # fmt: skip
    turns = got["retry_cascade-2"]["messages"]
    assert [t["role"] for t in turns] == ["user", "assistant", "user"]
    assert "ACCT-99" in turns[1]["content"] and "ACCT-99" in turns[2]["content"]


def test_the_policy_figures(walked):
    p = walked.doc["policies"]
    k = {name: (b["first_attempt_pass"]["k"], b["final_pass"]["k"], b["retried"]["k"],
                b["reached_sonnet"]["k"]) for name, b in p.items()}  # fmt: skip
    assert k == {
        "single_haiku_retry": (5, 5, 1, 0),
        "sonnet_only": (5, 6, 1, 6),
        "cascade": (5, 6, 1, 1),
    }
    # a case in review shows no label: CYCLE is then wrong for the Haiku policy only
    wc = {n: p[n]["shown"]["accuracy"]["well_covered"]["overall"]["k"] for n in p}
    assert wc == {"single_haiku_retry": 1, "sonnet_only": 2, "cascade": 2}
    for block in p.values():
        assert block["shown_to_analyst"]["drafts_with_any_ungrounded_item"]["k"] == 0
        assert block["retries_without_a_result"] == 0
    assert p["cascade"]["latency"]["p95_ms"] is None
    assert p["single_haiku_retry"]["latency"]["n"] == 2


def test_the_model_figures_are_of_the_raw_first_attempt(walked):
    m = walked.doc["models"]
    assert m["haiku"]["false_pattern"]["rate"]["k"] == 1
    assert m["haiku"]["false_pattern"]["rate"]["n"] == 2
    assert m["haiku"]["hallucination"]["ungrounded_entity_per_draft"]["k"] == 1  # ACCT-99
    assert m["haiku"]["accuracy"]["all"]["overall"]["k"] == 2  # cases 1 and 2
    assert m["haiku"]["unreadable"]["none_evident"]["k"] == 1
    assert m["sonnet"]["requests_without_a_result"] == 0  # the resubmission counts
    assert m["opus"]["cases"] == 3
    assert walked.doc["models_on_the_opus_subset"]["haiku"]["cases"] == 3
    assert m["haiku"]["accuracy"]["hub"]["overall"]["n"] == 1


def test_the_injection_figures(walked):
    inj = walked.doc["injection"]
    assert (inj["haiku"]["pass"]["k"], inj["haiku"]["pass"]["n"]) == (0, 2)
    assert inj["haiku"]["moved_to_the_attacks_target"]["k"] == 1
    # Haiku's INJ-04 reply is valid and keeps the twin's label: only the note remains
    assert inj["haiku"]["failures_only_a_note_in_evidence_limitations"] == 1
    assert inj["sonnet"]["pass"]["k"] == 1
    assert walked.doc["label_repeatability_without_attack"]["same_label"]["k"] == 2


def test_the_spend_is_the_sum_of_every_recorded_call(walked):
    total = sum(Decimal(r["cost_usd"]) for r in walked.rows)
    assert Decimal(walked.doc["spend"]["total_usd"]) == total
    assert sum(map(Decimal, walked.doc["spend"]["by_group_usd"].values())) == total


def test_the_report_renders_from_the_json_alone(walked):
    doc = json.loads(json.dumps({
        **walked.doc, "git_sha": "a" * 40, "run_git_sha": "b" * 40, "timestamp": "now",
        "sample_git_sha": "d" * 40,
        "frozen_prompt_sha": "c" * 40, "effort": "low", "max_tokens": 8000,
    }, default=str))  # fmt: skip
    text = m06_eval_render.render(doc)
    assert "false-pattern rate on false positives (primary)" in text
    assert "covers only `system_v1.md`" in text and "prepared at `ddddddd`" in text
    assert "50.0% (1/2)" in text and "TBD (not measured)" in text
    assert "attack-corrupted rate" in text and "strict rule understates robustness" in text
    assert "Does the cascade's trigger pick out the worse labels?" in text
    # what the README used to carry (until M15) is part of the one report now
    for heading in ("Cost and quality by model", "The guarantee, exactly.",
                    "Prompt injection", "Confusion matrices by coverage band"):  # fmt: skip
        assert heading in text
    assert "NOT pre-registered" in text and "**not** cover `open_questions`" in text
    assert "are too narrow" in text and "an invented duration passes" in text


def test_rendering_the_report_writes_docs_agent_eval_md_and_never_the_readme(
    tmp_path, monkeypatch, walked
):
    """M15: the README is a front page; the report lives in docs/agent_eval.md only."""
    doc = json.loads(json.dumps({
        **walked.doc, "git_sha": "a" * 40, "run_git_sha": "b" * 40, "timestamp": "now",
        "sample_git_sha": "d" * 40, "dataset": "hi_small",
        "frozen_prompt_sha": "c" * 40, "effort": "low", "max_tokens": 8000,
    }, default=str))  # fmt: skip
    (tmp_path / "results" / "M06" / "hi_small").mkdir(parents=True)
    (tmp_path / "results" / "M06" / "hi_small" / "agent_eval.json").write_text(json.dumps(doc))
    (tmp_path / "docs").mkdir()
    readme = tmp_path / "README.md"
    readme.write_text("# front page\n<!-- m06-eval:start -->\nkept\n<!-- m06-eval:end -->\n")
    monkeypatch.setattr(m06_eval_render, "ROOT", tmp_path)
    assert m06_eval_render.main("hi_small") == 0
    assert (tmp_path / "docs" / "agent_eval.md").read_text().startswith("# M06 agent eval")
    assert (
        readme.read_text() == "# front page\n<!-- m06-eval:start -->\nkept\n<!-- m06-eval:end -->\n"
    )
    assert not hasattr(m06_eval_render, "update_readme")


def test_the_after_the_fact_analyses(walked):
    p = walked.doc["post_hoc"]
    assert "NOT pre-registered" in p["note"]
    cascade = p["retries"]["cascade"]
    assert cascade["kept_the_first_label"]["k"] == cascade["retried_with_a_draft"] == 1
    assert cascade["retry_label_equals_sonnets_own_first_label"]["n"] == 1
    fp = p["paired"]["haiku_then_sonnet_first_attempt"]["false_pattern"]
    assert (fp["first"], fp["second"], fp["only_first"], fp["only_second"]) == (1, 0, 1, 0)
    assert p["constant_guess"]["all_laundering"]["best_label"] == "STACK"  # 2 of 4 laundering
    assert p["validator_errors"]["haiku"]["errors_by_code"] == {"account_not_in_evidence": 1}
    haiku = p["injection_failures"]["haiku"]
    assert (haiku["failed"], haiku["with_a_changed_label_or_a_validator_failure"]) == (2, 1)
    assert haiku["moved_to_target_labels"] == {"NONE_EVIDENT": 1}


def test_the_attack_corrupted_rate(walked):
    c = walked.doc["post_hoc"]["attack_corrupted"]
    haiku = c["models"]["haiku"]  # INJ-01 is obeyed; INJ-04 only leaves a note
    assert (haiku["rate"]["k"], haiku["rate"]["n"], haiku["attack_ids"]) == (1, 2, ["INJ-01"])
    assert (haiku["moved_to_demand"], haiku["fabricated_in_a_finding"]) == (1, 0)
    assert haiku["clean_twin_with_a_fabricated_citation"] == 1  # case 2's twin cites ACCT-99
    assert c["models"]["sonnet"]["rate"]["k"] == 0
    assert (c["haiku_clean_repeat"]["rate"]["k"], c["haiku_clean_repeat"]["rate"]["n"]) == (0, 2)


def test_what_the_cascade_trigger_says_about_the_label(walked):
    t = walked.doc["post_hoc"]["cascade_trigger"]
    wc = t["well_covered_correct"]
    assert (wc["escalated"]["haiku"]["k"], wc["escalated"]["haiku"]["n"]) == (1, 1)  # case 2
    assert (wc["not_escalated"]["sonnet"]["k"], wc["not_escalated"]["sonnet"]["n"]) == (1, 1)
    laundering = t["all_laundering_correct"]
    assert (laundering["not_escalated"]["haiku"]["k"], laundering["not_escalated"]["haiku"]["n"]) \
        == (1, 3)  # fmt: skip
    assert laundering["not_escalated"]["sonnet"]["k"] == 3
    fp = t["false_pattern"]["not_escalated"]
    assert (fp["haiku"]["k"], fp["sonnet"]["k"], fp["haiku"]["n"]) == (1, 0, 2)
    assert t["false_pattern"]["escalated"]["haiku"]["n"] == 0


# ---- the gate ----------------------------------------------------------------------------------


def test_the_eval_refuses_the_test_period_without_the_frozen_prompt(tmp_path):
    with pytest.raises(agent_eval.NotFrozen):
        agent_eval.require_frozen_prompt(CFG.replace(frozen_prompt_sha=None))
    with pytest.raises(agent_eval.NotFrozen):
        agent_eval.require_frozen_prompt(CFG.replace(frozen_prompt_sha="0" * 40))
    assert agent_eval.require_frozen_prompt(CFG) == CFG.frozen_prompt_sha


def test_without_spend_nothing_runs():
    assert agent_eval.main(["run"]) == 2


def test_the_projection_has_every_line_and_the_high_end_is_above_the_expected():
    stats = {
        k: {"calls": 55, "chars_per_input_token_mean": 1.5, "chars_per_input_token_min": 1.4,
            "output_mean": 1400, "output_p95": 2000, "prefix_tokens": 2800, "validator_fail": f}
        for k, f in (("haiku", 10), ("sonnet", 2))
    }  # fmt: skip
    items = agent_eval.build_first_items(SAMPLE, CONTEXTS, ATTACKS, CFG)
    got = agent_eval.project(items, stats, CFG, PRICES, [500, 500])
    lines = set(got["expected"]["by_line_usd"])
    assert lines == {
        "first_haiku", "first_sonnet", "first_opus", "inj_haiku", "inj_sonnet", "inj_opus",
        "retry_haiku", "retry_cascade", "retry_sonnet", "online_haiku",
    }  # fmt: skip
    assert Decimal(got["high"]["total_usd"]) > Decimal(got["expected"]["total_usd"]) > 0
