"""Deterministic validator of a case draft against its evidence (M06 §4, D11, D30).

OWNER: human (CLAUDE.md rule 4). Rules 1, 2, 3, 4, 7 and `validate()` were written by CC on the
owner's explicit instruction (D61). Rules 5, 6 and NUMBER_WHITELIST are still `TODO(human)`; the
tests that pin the behaviour are in tests/unit/test_validator.py and are XFAIL until a body exists.
`validate()` runs all seven rules, so it raises NotImplementedError until 5 and 6 are written: a
half-written validator must not let drafts through.

    validate(draft, evidence) -> list[ValidationError]      an empty list = the draft passes

The validator works on ALIASED text against ALIASED evidence (D26): accounts are `ACCT-n`, banks
`BANK-k`. It never calls a model and never reads labels. Its errors are fed back verbatim to the
model on the one semantic retry (M06 §3), so each message must name the offending item, like
"tx 4417 is not in the evidence".

Resolved in D61 (user, 2026-11-25): free-text tx ids ground against ALL evidence edges (rule 5
amounts stay finding-scoped); an alias in free text that is not in the evidence is an error; dates
and times match as whole tokens, never as bare components; the whitelist is {1, 2, 24, 72}.
Still the owner's: the number-token grammar of rule 6 (thousands separators, decimals).
"""

from __future__ import annotations

from dataclasses import dataclass

from services.agent.models import PATTERN_TYPES, CaseDraft, Evidence

# TODO(human): the small numbers rule 6(c) lets through, e.g. the "2" of "2-hop". Keep it short:
# every entry is a number the model may write without evidence.
NUMBER_WHITELIST: frozenset[str] = frozenset()


@dataclass(frozen=True)
class ValidationError:
    """One failed check. `rule` is the number in M06 §4 (1 to 7)."""

    rule: int
    code: str  # short stable name, e.g. "tx_not_in_evidence"
    message: str  # names the offending value; goes back to the model on the retry


def validate(draft: CaseDraft, evidence: Evidence) -> list[ValidationError]:
    """Run the seven rules and return every error, ordered by rule number.

    It does not stop at the first error: the retry prompt lists all of them. The call order is
    the rule order, so the result is ordered by rule (and, inside a rule, by finding).
    """
    errors: list[ValidationError] = []
    errors += check_pattern_type(draft)
    errors += check_findings_nonempty(draft)
    errors += check_tx_ids_exist(draft, evidence)
    errors += check_accounts_exist(draft, evidence)
    errors += check_amounts_match(draft, evidence)
    errors += check_numeric_grounding(draft, evidence)
    errors += check_no_future_tx(draft, evidence)
    return errors


def check_pattern_type(draft: CaseDraft) -> list[ValidationError]:
    """Rule 1. `pattern_type` is one of `models.PATTERN_TYPES`.

    The API schema already guarantees it; check anyway (enum casing is not guaranteed by the API).
    """
    if draft.pattern_type in PATTERN_TYPES:
        return []
    allowed = ", ".join(PATTERN_TYPES)
    message = f"pattern_type {draft.pattern_type!r} is not one of: {allowed}"
    return [ValidationError(1, "pattern_type_not_in_enum", message)]


def check_findings_nonempty(draft: CaseDraft) -> list[ValidationError]:
    """Rule 2. `findings` is non-empty unless `pattern_type == "NONE_EVIDENT"`."""
    if draft.findings or draft.pattern_type == "NONE_EVIDENT":
        return []
    message = (
        f"findings is empty but pattern_type is {draft.pattern_type!r}: list the findings that "
        "support it, or answer NONE_EVIDENT when the evidence shows no typology"
    )
    return [ValidationError(2, "findings_empty", message)]


def _unique(items: list) -> list:
    """The items without repeats, in their first-seen order."""
    return list(dict.fromkeys(items))


def check_tx_ids_exist(draft: CaseDraft, evidence: Evidence) -> list[ValidationError]:
    """Rule 3. Every `tx_id` of every finding is the id of an edge of the evidence."""
    known = {edge.tx_id for edge in evidence.edges}
    errors = []
    for number, finding in enumerate(draft.findings, start=1):
        for tx_id in _unique(finding.tx_ids):
            if tx_id not in known:
                message = f"tx {tx_id} cited in finding {number} is not in the evidence"
                errors.append(ValidationError(3, "tx_not_in_evidence", message))
    return errors


def check_accounts_exist(draft: CaseDraft, evidence: Evidence) -> list[ValidationError]:
    """Rule 4. Every account of every finding is the alias of a node of the evidence."""
    known = {node.account for node in evidence.nodes}
    errors = []
    for number, finding in enumerate(draft.findings, start=1):
        for account in _unique(finding.accounts):
            if account not in known:
                message = f"account {account} cited in finding {number} is not in the evidence"
                errors.append(ValidationError(4, "account_not_in_evidence", message))
    return errors


def check_amounts_match(draft: CaseDraft, evidence: Evidence) -> list[ValidationError]:
    """Rule 5. Each `amounts_usd[i]` equals, to the cent after rounding to 2 decimals, the
    amount of SOME transaction cited in THE SAME finding.

    The edge amount is `Edge.amount_usd_cents` (the paid side, models.py). `amounts_usd` is a
    float list: decide how you compare floats with integer cents without float noise.
    TODO(human)
    """
    raise NotImplementedError("TODO(human): rule 5")


def check_numeric_grounding(draft: CaseDraft, evidence: Evidence) -> list[ValidationError]:
    """Rule 6. Numeric grounding of the free text: `summary`, each `findings[].statement` and
    `pattern_rationale` (and no other field).

    Extract the number tokens; each must be (a) a cited tx_id, (b) a date or time component that
    is present in the evidence (the edge timestamps, in UTC), or (c) in `NUMBER_WHITELIST`.
    Anything else is an error that names the WHOLE token ("ungrounded number 7,777 in summary").
    Not numbers: the digits of the aliases (`ACCT-12`, `BANK-2`). An amount, even a true one, is
    not allowed in free text (the schema says amounts go only in `amounts_usd`).
    TODO(human)
    """
    raise NotImplementedError("TODO(human): rule 6")


def check_no_future_tx(draft: CaseDraft, evidence: Evidence) -> list[ValidationError]:
    """Rule 7. No cited `tx_id` is above `evidence.as_of_tx_id` (belt and braces: the evidence
    builder already refuses such edges, M06 §1).
    """
    errors = []
    for number, finding in enumerate(draft.findings, start=1):
        for tx_id in _unique(finding.tx_ids):
            if tx_id > evidence.as_of_tx_id:
                message = (
                    f"tx {tx_id} cited in finding {number} is after the case cutoff "
                    f"(tx {evidence.as_of_tx_id}); only transactions up to the cutoff may be cited"
                )
                errors.append(ValidationError(7, "tx_after_cutoff", message))
    return errors
