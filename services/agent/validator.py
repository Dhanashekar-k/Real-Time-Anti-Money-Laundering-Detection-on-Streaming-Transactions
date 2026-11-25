"""Deterministic validator of a case draft against its evidence (M06 §4, D11, D30).

OWNER: human (CLAUDE.md rule 4). Every body below is `TODO(human)`; the tests that pin the
behaviour are in tests/unit/test_validator.py and are XFAIL until a body exists.

    validate(draft, evidence) -> list[ValidationError]      an empty list = the draft passes

The validator works on ALIASED text against ALIASED evidence (D26): accounts are `ACCT-n`, banks
`BANK-k`. It never calls a model and never reads labels. Its errors are fed back verbatim to the
model on the one semantic retry (M06 §3), so each message must name the offending item, like
"tx 4417 is not in the evidence".

Decisions that are yours, listed here so they end up in a decision entry and not only in code:
- the number-token grammar of rule 6 (thousands separators, decimals, dates, times, ids);
- what "a cited tx_id" means for the summary: cited by any finding, or by the same finding only;
- whether a free-text mention of an alias that is not in the evidence ("ACCT-9") is an error
  (the manual's seven rules do not say; the tests do not pin it);
- the whitelist of small numbers ("2-hop").
"""

from __future__ import annotations

from dataclasses import dataclass

from services.agent.models import CaseDraft, Evidence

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

    TODO(human): call the seven functions below, concatenate. Do not stop at the first error: the
    retry prompt lists all of them.
    """
    raise NotImplementedError("TODO(human): validate")


def check_pattern_type(draft: CaseDraft) -> list[ValidationError]:
    """Rule 1. `pattern_type` is one of `models.PATTERN_TYPES`.

    The API schema already guarantees it; check anyway (enum casing is not guaranteed by the API).
    TODO(human)
    """
    raise NotImplementedError("TODO(human): rule 1")


def check_findings_nonempty(draft: CaseDraft) -> list[ValidationError]:
    """Rule 2. `findings` is non-empty unless `pattern_type == "NONE_EVIDENT"`.

    TODO(human)
    """
    raise NotImplementedError("TODO(human): rule 2")


def check_tx_ids_exist(draft: CaseDraft, evidence: Evidence) -> list[ValidationError]:
    """Rule 3. Every `tx_id` of every finding is the id of an edge of the evidence.

    TODO(human)
    """
    raise NotImplementedError("TODO(human): rule 3")


def check_accounts_exist(draft: CaseDraft, evidence: Evidence) -> list[ValidationError]:
    """Rule 4. Every account of every finding is the alias of a node of the evidence.

    TODO(human)
    """
    raise NotImplementedError("TODO(human): rule 4")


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

    TODO(human)
    """
    raise NotImplementedError("TODO(human): rule 7")
