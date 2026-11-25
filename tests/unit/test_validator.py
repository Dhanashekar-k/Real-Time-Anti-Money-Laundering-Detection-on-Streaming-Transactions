"""M06 §4: the draft validator. Tests first (CLAUDE.md rule 3); the body is OWNER: human.

While a validator function raises NotImplementedError its tests are XFAIL (same convention as
tests/golden/test_golden.py), so `make test` stays green and each test turns into a real pass or
fail as the bodies are written. The tests that do not call the validator (scaffold, contract,
fixture) run now.

What each rule test pins is the BEHAVIOUR in the manual, nothing about how it is coded:
  - the mutation breaks exactly one rule, so the expected set of rule numbers is one number;
  - the error message names the offending value (it goes back to the model on the retry).
Open choices (number grammar, "cited tx_id" scope, an unknown alias in free text) are left
unpinned on purpose; they are the owner's, see the module docstring of the validator.
"""

from __future__ import annotations

import inspect
import json
from datetime import UTC, datetime
from pathlib import Path

import jsonschema
import pytest

from services.agent import validator
from services.agent.models import PATTERN_TYPES, CaseDraft, Edge, Evidence, Finding, Node

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = json.loads((ROOT / "contracts" / "agent_output.schema.json").read_text())


def _ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso).replace(tzinfo=UTC).timestamp() * 1000)


def _edge(tx_id, ts, sender, receiver, cents, *, alerted=False, fmt="WIRE") -> Edge:
    return Edge(
        tx_id=tx_id,
        event_ts_ms=_ms(ts),
        sender=sender,
        receiver=receiver,
        amount_usd_cents=cents,
        payment_currency="USD",
        receiving_currency="USD",
        payment_format=fmt,
        alerted=alerted,
    )


def make_evidence(extra_edges: tuple[Edge, ...] = ()) -> Evidence:
    """Subject ACCT-1 at BANK-1 receives, then fans out. Times are UTC; the dates are 2022-09-07
    and 2022-09-08; as_of is tx 4420. Cents -> USD: 4401 5000.00, 4410 1210.55, 4411 987.60,
    4415 1200.00, 4420 2.50."""
    nodes = [
        Node(account="ACCT-1", bank="BANK-1", hop=0),
        Node(account="ACCT-2", bank="BANK-1", hop=1),
        Node(account="ACCT-3", bank="BANK-2", hop=1),
        Node(account="ACCT-4", bank="BANK-2", hop=1),
        Node(account="ACCT-5", bank="BANK-2", hop=2),
    ]
    edges = [
        _edge(4401, "2022-09-07T09:30:00", "ACCT-2", "ACCT-1", 500000),
        _edge(4410, "2022-09-07T14:05:00", "ACCT-1", "ACCT-3", 121055, alerted=True),
        _edge(4411, "2022-09-07T14:06:00", "ACCT-1", "ACCT-4", 98760, alerted=True),
        _edge(4415, "2022-09-07T14:20:00", "ACCT-3", "ACCT-5", 120000),
        _edge(4420, "2022-09-08T01:15:00", "ACCT-1", "ACCT-2", 250),
        *extra_edges,
    ]
    return Evidence(
        as_of_tx_id=4420,
        as_of_ts_ms=_ms("2022-09-08T01:15:00"),
        nodes=nodes,
        edges=edges,
        truncated=False,
        total_edges=len(edges),
    )


def make_draft() -> CaseDraft:
    """A draft that is fully valid against make_evidence()."""
    return CaseDraft(
        summary=(
            "ACCT-1 received a large inbound transfer and shortly afterwards sent funds to two "
            "distinct accounts at BANK-2, a spread consistent with fan-out."
        ),
        pattern_type="FAN_OUT",
        pattern_rationale=(
            "One account pays several counterparties within minutes of each other, which is the "
            "shape of a fan-out."
        ),
        findings=[
            Finding(
                statement="ACCT-1 sent funds to ACCT-3 and ACCT-4 within minutes of each other.",
                tx_ids=[4410, 4411],
                accounts=["ACCT-1", "ACCT-3", "ACCT-4"],
                amounts_usd=[1210.55, 987.60],
            ),
            Finding(
                statement="ACCT-3 passed funds on to ACCT-5 afterwards.",
                tx_ids=[4415],
                accounts=["ACCT-3", "ACCT-5"],
                amounts_usd=[1200.00],
            ),
        ],
        open_questions=["Who owns ACCT-5?"],
        evidence_limitations="Window limited to 72h before the alert.",
    )


def run(fn, *args):
    """Call a validator function; XFAIL while its body is still the owner's TODO."""
    try:
        return fn(*args)
    except NotImplementedError:
        pytest.xfail("validator body not written yet (OWNER: human)")


def rules_of(errors) -> set[int]:
    return {e.rule for e in errors}


def with_finding(draft: CaseDraft, index: int, **update) -> CaseDraft:
    findings = list(draft.findings)
    findings[index] = findings[index].model_copy(update=update)
    return draft.model_copy(update={"findings": findings})


# ---- scaffold, contract and fixture: these run now -------------------------------------------


def test_models_match_contract():
    props = CONTRACT["properties"]
    assert set(CaseDraft.model_fields) == set(props)
    assert set(CONTRACT["required"]) == set(props)
    assert tuple(props["pattern_type"]["enum"]) == PATTERN_TYPES
    item = props["findings"]["items"]
    assert set(Finding.model_fields) == set(item["properties"]) == set(item["required"])


def test_the_valid_fixture_conforms_to_the_contract_schema():
    jsonschema.validate(make_draft().model_dump(), CONTRACT)


def test_the_valid_fixture_is_grounded_by_plain_arithmetic():
    """Independent of the validator, so a fixture mistake cannot hide as a validator bug."""
    ev, draft = make_evidence(), make_draft()
    cents = {e.tx_id: e.amount_usd_cents for e in ev.edges}
    accounts = {n.account for n in ev.nodes}
    for f in draft.findings:
        assert set(f.tx_ids) <= set(cents)
        assert set(f.accounts) <= accounts
        assert all(any(round(a * 100) == cents[t] for t in f.tx_ids) for a in f.amounts_usd)
    assert max(cents) <= ev.as_of_tx_id


def test_the_scaffold_exposes_seven_rules_and_validate():
    expected = {
        "check_pattern_type": ["draft"],
        "check_findings_nonempty": ["draft"],
        "check_tx_ids_exist": ["draft", "evidence"],
        "check_accounts_exist": ["draft", "evidence"],
        "check_amounts_match": ["draft", "evidence"],
        "check_numeric_grounding": ["draft", "evidence"],
        "check_no_future_tx": ["draft", "evidence"],
        "validate": ["draft", "evidence"],
    }
    for name, params in expected.items():
        assert list(inspect.signature(getattr(validator, name)).parameters) == params, name
    assert isinstance(validator.NUMBER_WHITELIST, frozenset)


# ---- the draft that is valid ------------------------------------------------------------------


def test_a_valid_draft_has_no_errors():
    assert run(validator.validate, make_draft(), make_evidence()) == []


def test_none_evident_with_no_findings_is_valid():
    draft = make_draft().model_copy(
        update={
            "summary": "No typology is evident in the evidence shown.",
            "pattern_type": "NONE_EVIDENT",
            "pattern_rationale": "The transfers do not form a recognisable structure.",
            "findings": [],
        }
    )
    assert run(validator.validate, draft, make_evidence()) == []


# ---- rule 1 and 2 ------------------------------------------------------------------------------


def test_rule1_a_pattern_type_outside_the_enum_is_an_error():
    # model_copy(update=...) skips pydantic's Literal check, as a malformed API reply would
    draft = make_draft().model_copy(update={"pattern_type": "FAN-OUT"})
    errors = run(validator.validate, draft, make_evidence())
    assert rules_of(errors) == {1}
    assert "FAN-OUT" in errors[0].message


def test_rule2_no_findings_is_an_error_unless_none_evident():
    draft = make_draft().model_copy(update={"findings": []})
    errors = run(validator.validate, draft, make_evidence())
    assert rules_of(errors) == {2}


# ---- rule 3, 4 and 7: ids and accounts exist ---------------------------------------------------


def test_rule3_a_tx_id_that_is_not_in_the_evidence_is_an_error():
    draft = with_finding(make_draft(), 0, tx_ids=[4410, 4412], amounts_usd=[1210.55])
    errors = run(validator.validate, draft, make_evidence())
    assert rules_of(errors) == {3}
    assert "4412" in errors[0].message


def test_rule4_an_account_that_is_not_in_the_evidence_is_an_error():
    draft = with_finding(make_draft(), 0, accounts=["ACCT-1", "ACCT-99"])
    errors = run(validator.validate, draft, make_evidence())
    assert rules_of(errors) == {4}
    assert "ACCT-99" in errors[0].message


def test_rule7_a_tx_after_the_as_of_tx_is_an_error_even_if_the_evidence_holds_it():
    late = _edge(4421, "2022-09-08T01:16:00", "ACCT-1", "ACCT-2", 1000)
    draft = with_finding(
        make_draft(), 0, tx_ids=[4421], accounts=["ACCT-1", "ACCT-2"], amounts_usd=[]
    )
    errors = run(validator.validate, draft, make_evidence((late,)))
    assert rules_of(errors) == {7}
    assert "4421" in errors[0].message


# ---- rule 5: amounts ---------------------------------------------------------------------------


def test_rule5_an_amount_that_matches_no_cited_tx_is_an_error():
    draft = with_finding(make_draft(), 0, amounts_usd=[1200.00, 987.60])
    errors = run(validator.validate, draft, make_evidence())
    assert rules_of(errors) == {5}
    assert "1200" in errors[0].message


def test_rule5_the_amount_of_a_tx_cited_by_another_finding_does_not_count():
    # 1200.00 is tx 4415, cited by finding 2, not by finding 1
    draft = with_finding(make_draft(), 0, amounts_usd=[1210.55, 1200.00])
    assert rules_of(run(validator.validate, draft, make_evidence())) == {5}


@pytest.mark.parametrize("amount", [1210.554, 1210.5500000000002])
def test_rule5_equal_to_the_cent_after_rounding_to_two_decimals_passes(amount):
    draft = with_finding(make_draft(), 0, amounts_usd=[amount, 987.60])
    assert run(validator.validate, draft, make_evidence()) == []


def test_rule5_one_cent_off_is_an_error():
    draft = with_finding(make_draft(), 0, amounts_usd=[1210.56, 987.60])
    assert rules_of(run(validator.validate, draft, make_evidence())) == {5}


def test_rule5_an_amount_may_match_either_cited_tx_and_none_is_allowed():
    one_amount = with_finding(make_draft(), 0, amounts_usd=[987.60])  # 4410 and 4411 cited
    no_amount = with_finding(make_draft(), 0, amounts_usd=[])
    assert run(validator.validate, one_amount, make_evidence()) == []
    assert run(validator.validate, no_amount, make_evidence()) == []


# ---- rule 6: numeric grounding of free text ----------------------------------------------------


def _with_text(draft: CaseDraft, field: str, text: str) -> CaseDraft:
    if field == "statement":
        return with_finding(draft, 0, statement=text)
    return draft.model_copy(update={field: text})


@pytest.mark.parametrize("field", ["summary", "pattern_rationale", "statement"])
@pytest.mark.parametrize("number", ["7,777", "3.5", "11"])
def test_rule6_an_ungrounded_number_is_an_error_naming_the_whole_token(field, number):
    text = f"ACCT-1 made {number} payments to accounts at BANK-2."
    errors = run(validator.validate, _with_text(make_draft(), field, text), make_evidence())
    assert rules_of(errors) == {6}
    assert number in errors[0].message  # "7,777", not "7" and "777"


def test_rule6_a_true_amount_is_still_an_error_in_free_text():
    text = "ACCT-1 paid $1,210.55 to ACCT-3."  # amounts belong only in amounts_usd
    errors = run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence())
    assert rules_of(errors) == {6}
    assert "1,210.55" in errors[0].message


def test_rule6_a_tx_id_cited_by_the_same_finding_may_be_written_in_its_statement():
    text = "ACCT-1 paid ACCT-3 in transaction 4410 and ACCT-4 in transaction 4411."
    draft = _with_text(make_draft(), "statement", text)
    assert run(validator.validate, draft, make_evidence()) == []


def test_rule6_a_date_and_a_time_that_are_in_the_evidence_are_grounded():
    text = "On 2022-09-07 at 14:05 ACCT-1 sent funds to ACCT-3."
    assert run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence()) == []


def test_rule6_a_date_that_is_not_in_the_evidence_is_an_error():
    text = "On 2022-09-12 ACCT-1 sent funds to ACCT-3."
    errors = run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence())
    assert rules_of(errors) == {6}
    assert "12" in errors[0].message


def test_rule6_the_whitelisted_two_hop_passes():
    text = "A 2-hop path leads from ACCT-1 to ACCT-5 through ACCT-3."
    draft = _with_text(make_draft(), "pattern_rationale", text)
    assert run(validator.validate, draft, make_evidence()) == []


def test_rule6_the_digits_of_aliases_are_not_numbers():
    text = "ACCT-1, ACCT-2, ACCT-3, ACCT-4 and ACCT-5 at BANK-1 and BANK-2 are all involved."
    assert run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence()) == []


def test_rule6_scans_only_the_summary_the_statements_and_the_rationale():
    draft = make_draft().model_copy(
        update={
            "evidence_limitations": "Window limited to 72h; 4 accounts at other banks not visible.",
            "open_questions": ["Is 7,777 the usual monthly volume of ACCT-1?"],
        }
    )
    assert run(validator.validate, draft, make_evidence()) == []


# ---- validate(): all errors, in rule order -----------------------------------------------------


def test_validate_returns_every_error_in_rule_order_not_only_the_first():
    draft = with_finding(
        make_draft(), 0, tx_ids=[4410, 4412], accounts=["ACCT-1", "ACCT-99"], amounts_usd=[1210.55]
    )
    errors = run(validator.validate, draft, make_evidence())
    assert [e.rule for e in errors] == [3, 4]


def test_each_error_has_a_rule_number_a_code_and_a_message():
    draft = with_finding(make_draft(), 0, tx_ids=[4410, 4412], amounts_usd=[1210.55])
    for e in run(validator.validate, draft, make_evidence()):
        assert isinstance(e, validator.ValidationError)
        assert e.rule in range(1, 8)
        assert e.code
        assert e.message


# ---- rules 1, 2, 3, 4, 7 called directly: these run now (the bodies exist) ---------------------


def test_direct_rule1_accepts_every_enum_value_and_rejects_others():
    for value in PATTERN_TYPES:
        draft = make_draft().model_copy(update={"pattern_type": value})
        assert validator.check_pattern_type(draft) == []
    for bad in ("FAN-OUT", "fan_out", "Fan_Out", ""):
        draft = make_draft().model_copy(update={"pattern_type": bad})
        errors = validator.check_pattern_type(draft)
        assert [e.rule for e in errors] == [1]
        assert repr(bad) in errors[0].message


def test_direct_rule2_only_an_empty_findings_list_with_a_pattern_is_an_error():
    empty = make_draft().model_copy(update={"findings": []})
    assert [e.rule for e in validator.check_findings_nonempty(empty)] == [2]
    none = empty.model_copy(update={"pattern_type": "NONE_EVIDENT"})
    assert validator.check_findings_nonempty(none) == []
    assert validator.check_findings_nonempty(make_draft()) == []
    # NONE_EVIDENT that still lists findings is not a rule 2 matter
    assert (
        validator.check_findings_nonempty(
            make_draft().model_copy(update={"pattern_type": "NONE_EVIDENT"})
        )
        == []
    )


def test_direct_rule3_names_the_tx_and_the_finding_and_reports_a_repeat_once():
    draft = with_finding(make_draft(), 0, tx_ids=[4412, 4410, 4412])
    draft = with_finding(draft, 1, tx_ids=[4415, 7000])
    errors = validator.check_tx_ids_exist(draft, make_evidence())
    assert [e.rule for e in errors] == [3, 3]
    assert "4412" in errors[0].message and "finding 1" in errors[0].message
    assert "7000" in errors[1].message and "finding 2" in errors[1].message
    assert validator.check_tx_ids_exist(make_draft(), make_evidence()) == []


def test_direct_rule4_names_the_account_and_the_finding():
    draft = with_finding(make_draft(), 1, accounts=["ACCT-3", "ACCT-42", "ACCT-42"])
    errors = validator.check_accounts_exist(draft, make_evidence())
    assert [e.rule for e in errors] == [4]
    assert "ACCT-42" in errors[0].message and "finding 2" in errors[0].message
    assert validator.check_accounts_exist(make_draft(), make_evidence()) == []


def test_direct_rule7_the_cutoff_itself_is_allowed_one_above_is_not():
    ev = make_evidence((_edge(4421, "2022-09-08T01:16:00", "ACCT-1", "ACCT-2", 1000),))
    at = with_finding(make_draft(), 0, tx_ids=[4420], amounts_usd=[2.50])
    above = with_finding(make_draft(), 0, tx_ids=[4421], amounts_usd=[10.00])
    assert validator.check_no_future_tx(at, ev) == []
    errors = validator.check_no_future_tx(above, ev)
    assert [e.rule for e in errors] == [7]
    assert "4421" in errors[0].message and "4420" in errors[0].message


def test_direct_rule7_fires_for_an_unknown_future_tx_too_so_it_does_not_rely_on_rule3():
    draft = with_finding(make_draft(), 0, tx_ids=[9999], amounts_usd=[])
    assert [e.rule for e in validator.check_no_future_tx(draft, make_evidence())] == [7]
    assert [e.rule for e in validator.check_tx_ids_exist(draft, make_evidence())] == [3]


def test_validate_calls_all_seven_rules_and_returns_all_errors_in_rule_order(monkeypatch):
    """Rules 5 and 6 are the owner's and still raise; stub them to check the aggregation itself."""
    called = []

    def stub(name):
        def fn(draft, evidence):
            called.append(name)
            return []

        return fn

    monkeypatch.setattr(validator, "check_amounts_match", stub("5"))
    monkeypatch.setattr(validator, "check_numeric_grounding", stub("6"))
    ev = make_evidence((_edge(4421, "2022-09-08T01:16:00", "ACCT-1", "ACCT-2", 1000),))
    draft = make_draft().model_copy(update={"pattern_type": "FAN-OUT"})
    draft = with_finding(draft, 0, tx_ids=[4410, 4412], accounts=["ACCT-1", "ACCT-99"])
    draft = with_finding(draft, 1, tx_ids=[4421], accounts=["ACCT-1"], amounts_usd=[])
    errors = validator.validate(draft, ev)
    assert [e.rule for e in errors] == [1, 3, 4, 7]
    assert sorted(called) == ["5", "6"]


def test_validate_does_not_pass_a_draft_while_rules_5_and_6_are_unwritten():
    """Fail closed: a half-written validator raises, it does not return []."""
    try:
        errors = validator.validate(make_draft(), make_evidence())
    except NotImplementedError:
        return
    # once the owner has written rules 5 and 6, the valid draft must pass
    assert errors == []


# ---- rule 6: the resolutions of D61 (XFAIL until the owner writes the body) --------------------


def test_rule6_a_tx_id_of_the_evidence_that_no_finding_cites_is_grounded():
    text = "Earlier, ACCT-2 had paid ACCT-1 in transaction 4401."
    assert run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence()) == []


@pytest.mark.parametrize("alias", ["ACCT-9", "BANK-7"])
def test_rule6_an_alias_in_free_text_that_is_not_in_the_evidence_is_an_error(alias):
    text = f"ACCT-1 also moved funds towards {alias}."
    errors = run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence())
    assert rules_of(errors) == {6}
    assert alias in errors[0].message


def test_rule6_a_bare_number_is_not_grounded_by_a_date_or_time_component():
    # 5 is the minute of 14:05 in the evidence; as a bare number it is still ungrounded
    text = "ACCT-1 paid 5 accounts."
    errors = run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence())
    assert rules_of(errors) == {6}
    assert "5" in errors[0].message


# ---- rule 6: calibration (2026-11-25) — intended flags on realistic drafts; DO NOT loosen ------


def test_rule6_calibration_a_twelve_hour_clock_time_is_flagged():
    # evidence renders time in 24h; "2:05 PM" (= 14:05) is a format deviation and is flagged
    text = "At 2:05 PM ACCT-1 began moving funds outward."
    errors = run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence())
    assert rules_of(errors) == {6}


def test_rule6_calibration_a_non_iso_date_is_flagged():
    text = "On September 7 ACCT-1 fanned funds out to ACCT-3 and ACCT-4."
    errors = run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence())
    assert rules_of(errors) == {6}


def test_rule6_calibration_a_stated_duration_is_flagged():
    # a computed duration is unverifiable from the evidence; the model must cite timestamps
    text = "ACCT-1 dispersed the funds within 30 minutes of receiving them."
    errors = run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence())
    assert rules_of(errors) == {6}


def test_rule6_calibration_window_phrases_pass():
    text = "Within the 72-hour window the subject's outflows spiked in a 24h burst."
    assert run(validator.validate, _with_text(make_draft(), "summary", text), make_evidence()) == []
