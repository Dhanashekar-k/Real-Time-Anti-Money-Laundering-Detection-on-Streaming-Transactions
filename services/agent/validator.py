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
and times match as whole tokens, never as bare components; rule 6(c) whitelists structural
phrases ("2-hop", "72-hour"), not bare numbers, so NUMBER_WHITELIST is empty. Rules 5 and 6 were
written by the owner on 2026-11-25.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from services.agent.models import PATTERN_TYPES, CaseDraft, Evidence
from services.agent.timefmt import date_token, time_token

# Rule 6(c): structural references the model may write without per-case evidence are matched as
# whole PHRASES (``_WHITELIST_PHRASES`` below), not as bare numbers, so a hallucinated bare count
# such as "2 transfers" is still caught. NUMBER_WHITELIST therefore stays empty (D61, 2026-11-25).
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
    """Rule 5. Each ``amounts_usd[i]`` of a finding equals, to the cent, the paid-side USD amount
    of SOME transaction THAT SAME finding cites -- not merely some transaction in the case. An
    amount that is real but belongs to a tx cited by a different finding is an error.

    The edge amount is ``Edge.amount_usd_cents`` (integer USD cents, paid side). The draft amounts
    are floats, so the match is done in integer cents via ``round(a * 100)``, which absorbs float
    noise: 1210.554 and 1210.5500000000002 both land on 121055, while 1210.56 lands on 121056.
    """
    cents_of = {edge.tx_id: edge.amount_usd_cents for edge in evidence.edges}
    errors: list[ValidationError] = []
    for position, finding in enumerate(draft.findings, start=1):
        cited_cents = {cents_of[t] for t in finding.tx_ids if t in cents_of}
        for amount in finding.amounts_usd:
            if round(amount * 100) not in cited_cents:
                errors.append(
                    ValidationError(
                        5,
                        "amount_not_in_cited_tx",
                        f"amount {amount:.2f} in finding {position} matches no transaction that "
                        "finding cites (an amount must equal a cited transaction, to the cent)",
                    )
                )
    return errors


# Rule 6 token grammar. Structural references (a hop count, the window lengths the prompt states)
# may appear without per-case evidence, but only as whole PHRASES -- so a bare count like
# "2 transfers" is NOT whitelisted and is still flagged. Aliases, whole dates and whole times are
# recognised and blanked before the numbers that remain are checked against the evidence tx ids.
_ALIAS = re.compile(r"\b(ACCT|BANK)-\d+\b")
_DATE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")
_TIME = re.compile(r"\b\d{1,2}:\d{2}\b")
_WHITELIST_PHRASES = re.compile(r"\b\d+[-\s]?(?:hop|hours?|hrs?|h|days?)\b", re.IGNORECASE)
_NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?")


def _norm_time(token: str) -> str:
    """'1:15' and '01:15' both to '01:15', so a narrative time matches the evidence rendering."""
    hour, minute = token.split(":")
    return f"{int(hour):02d}:{minute}"


def check_numeric_grounding(draft: CaseDraft, evidence: Evidence) -> list[ValidationError]:
    """Rule 6. Every number and alias in the FREE TEXT -- ``summary``, each ``findings[].statement``
    and ``pattern_rationale``, and no other field -- must trace to the evidence.

    An alias (``ACCT-n``/``BANK-k``) must name a node; an unknown one is a hallucinated account,
    and its digits are never counted as a number. A whole date or time token must be one the
    evidence holds, matched WHOLE and never by component (so "5" is not grounded by the minute of
    14:05). A number that remains must be the tx id of some evidence edge -- any edge, not only a
    cited one (D61) -- or a whitelisted structural phrase. An amount, even a true one, is never
    allowed in free text. Each failure names the whole offending token for the retry.
    """
    known_accounts = {node.account for node in evidence.nodes}
    known_banks = {node.bank for node in evidence.nodes}
    edge_tx_ids = {edge.tx_id for edge in evidence.edges}
    evidence_dates = {date_token(edge.event_ts_ms) for edge in evidence.edges}
    evidence_times = {time_token(edge.event_ts_ms) for edge in evidence.edges}

    fields = [("summary", draft.summary), ("pattern_rationale", draft.pattern_rationale)]
    for position, finding in enumerate(draft.findings, start=1):
        fields.append((f"finding {position} statement", finding.statement))

    errors: list[ValidationError] = []
    for where, text in fields:
        working = text

        # Aliases: flag any that name no node, then blank every alias so its digits are not scanned.
        for match in _ALIAS.finditer(working):
            token, prefix = match.group(0), match.group(1)
            known = known_accounts if prefix == "ACCT" else known_banks
            if token not in known:
                errors.append(
                    ValidationError(
                        6,
                        "alias_not_in_evidence",
                        f"alias {token} in {where} is not in the evidence",
                    )
                )
        working = _ALIAS.sub(" ", working)

        # Whole dates, then whole times; blank each kind before scanning the next.
        for match in _DATE.finditer(working):
            token = match.group(0)
            if token not in evidence_dates:
                errors.append(
                    ValidationError(
                        6, "date_not_in_evidence", f"ungrounded date {token} in {where}"
                    )
                )
        working = _DATE.sub(" ", working)
        for match in _TIME.finditer(working):
            token = match.group(0)
            if _norm_time(token) not in evidence_times:
                errors.append(
                    ValidationError(
                        6, "time_not_in_evidence", f"ungrounded time {token} in {where}"
                    )
                )
        working = _TIME.sub(" ", working)

        # Whitelisted structural phrases are grounded; blank them before the numbers are counted.
        working = _WHITELIST_PHRASES.sub(" ", working)

        # Any number left must be the tx id of an evidence edge (or a bare whitelist entry).
        for match in _NUMBER.finditer(working):
            token = match.group(0)
            bare = token.replace(",", "")
            grounded = ("." not in bare and int(bare) in edge_tx_ids) or token in NUMBER_WHITELIST
            if not grounded:
                errors.append(
                    ValidationError(6, "ungrounded_number", f"ungrounded number {token} in {where}")
                )
    return errors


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
