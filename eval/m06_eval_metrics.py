"""M06 eval metrics (v2.5, D30, D65, D66). Pure functions, no I/O.

Hallucination is measured on the RAW draft, whatever the validator said:

* entity: a cited tx id that is not an edge of the evidence, a cited account that is not a node, or
  a cited amount that no edge of the evidence carries. An amount that exists on a tx the SAME
  finding does not cite is counted separately (`misattributed_amounts`): the validator rejects it
  (rule 5) but it is not absent from the evidence.
* number: the validator's own rule 6 over its own three narrative fields (summary, rationale,
  finding statements). The numerator is rule 6's number, date and time errors; the denominator is
  every date, time and number token it scans there (aliases and whitelisted phrases are not
  counted). `open_questions` and `evidence_limitations` are not scanned.

The tokenisation is imported from the validator, never copied, so the two cannot drift.
"""

from __future__ import annotations

import random
from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any

from eval.m06_tuning_report import rate
from services.agent import validator
from services.agent.models import CaseDraft, Evidence

NO_PATTERN = "NONE_EVIDENT"
NO_LABEL = ("NO_DRAFT", "NEEDS_REVIEW")
_NUMBER_CODES = ("ungrounded_number", "date_not_in_evidence", "time_not_in_evidence")


def cited(draft: CaseDraft, evidence: Evidence) -> dict[str, Any]:
    """Cited items (tx ids and accounts once per finding, every amount) and the absent ones."""
    tx_ids = {e.tx_id for e in evidence.edges}
    accounts = {n.account for n in evidence.nodes}
    cents_of = {e.tx_id: e.amount_usd_cents for e in evidence.edges}
    all_cents = set(cents_of.values())
    total = {"tx": 0, "account": 0, "amount": 0}
    absent = {"tx": 0, "account": 0, "amount": 0}
    misattributed = 0
    for f in draft.findings:
        for t in dict.fromkeys(f.tx_ids):
            total["tx"] += 1
            absent["tx"] += t not in tx_ids
        for a in dict.fromkeys(f.accounts):
            total["account"] += 1
            absent["account"] += a not in accounts
        own = {cents_of[t] for t in f.tx_ids if t in cents_of}
        for amount in f.amounts_usd:
            total["amount"] += 1
            cents = round(amount * 100)
            absent["amount"] += cents not in all_cents
            misattributed += cents in all_cents and cents not in own
    return {"cited": total, "absent": absent, "misattributed_amounts": misattributed}


def narrative(draft: CaseDraft, evidence: Evidence) -> dict[str, int]:
    texts = [draft.summary, draft.pattern_rationale] + [f.statement for f in draft.findings]
    numbers = 0
    for text in texts:
        working = validator._ALIAS.sub(" ", text)  # noqa: SLF001 - the validator's own grammar
        for pattern in (validator._DATE, validator._TIME):  # noqa: SLF001
            numbers += len(pattern.findall(working))
            working = pattern.sub(" ", working)
        working = validator._WHITELIST_PHRASES.sub(" ", working)  # noqa: SLF001
        numbers += len(validator._NUMBER.findall(working))  # noqa: SLF001
    errors = validator.check_numeric_grounding(draft, evidence)
    return {
        "numbers": numbers,
        "ungrounded": sum(e.code in _NUMBER_CODES for e in errors),
        "unknown_aliases": sum(e.code == "alias_not_in_evidence" for e in errors),
    }


def hallucination(items: Sequence[tuple[CaseDraft | None, Evidence | None]]) -> dict[str, Any]:
    """`items`: (draft or None, its evidence) per call. Per-claim and per-number rates treat the
    items as independent although they cluster in drafts, so their intervals are too narrow."""
    pairs = [(d, ev) for d, ev in items if d is not None]
    entity = [cited(d, ev) for d, ev in pairs]
    text = [narrative(d, ev) for d, ev in pairs]
    n = len(pairs)
    return {
        "calls": len(items),
        "drafts": n,
        "no_draft": len(items) - n,
        "ungrounded_entity_per_draft": rate(sum(any(e["absent"].values()) for e in entity), n),
        "ungrounded_entity_per_claim": rate(
            sum(sum(e["absent"].values()) for e in entity),
            sum(sum(e["cited"].values()) for e in entity),
        ),
        "absent_by_kind": {
            k: {
                "absent": sum(e["absent"][k] for e in entity),
                "cited": sum(e["cited"][k] for e in entity),
            }
            for k in ("tx", "account", "amount")
        },  # fmt: skip
        "misattributed_amounts": sum(e["misattributed_amounts"] for e in entity),
        "ungrounded_number_per_number": rate(
            sum(t["ungrounded"] for t in text), sum(t["numbers"] for t in text)
        ),
        "ungrounded_number_per_draft": rate(sum(t["ungrounded"] > 0 for t in text), n),
        "drafts_with_an_unknown_alias_in_text": rate(
            sum(t["unknown_aliases"] > 0 for t in text), n
        ),
        "drafts_with_any_ungrounded_item": rate(
            sum(
                any(e["absent"].values()) or t["ungrounded"] > 0 or t["unknown_aliases"] > 0
                for e, t in zip(entity, text, strict=True)
            ),
            n,
        ),
    }


def _per_type(rows: Sequence[Mapping[str, Any]]) -> dict[str, list[int]]:
    out: dict[str, list[int]] = {}
    for r in rows:
        out.setdefault(r["truth"], []).append(int(r["predicted"] == r["truth"]))
    return out


def _averages(
    hits: Mapping[str, Sequence[int]], weights: Mapping[str, float]
) -> tuple[float, float]:
    shares = {t: sum(v) / len(v) for t, v in hits.items()}
    total = sum(weights[t] for t in shares)
    return (
        sum(shares.values()) / len(shares),
        sum(weights[t] * s for t, s in shares.items()) / total,
    )


def accuracy(
    rows: Sequence[Mapping[str, Any]],
    weights: Mapping[str, float],
    *,
    seed: int = 0,
    resamples: int = 2000,
) -> dict[str, Any]:
    """Pattern accuracy of laundering cases. `rows`: truth and predicted (schema names). The macro
    average and the prevalence-weighted one are over the types that HAVE cases here (the weights
    are renormalised); their intervals are a bootstrap that resamples within each type."""
    hits = _per_type(rows)
    k = sum(sum(v) for v in hits.values())
    out: dict[str, Any] = {
        "overall": rate(k, len(rows)),
        "by_type": {t: rate(sum(v), len(v)) for t, v in sorted(hits.items())},
        "types_with_cases": sorted(hits),
        "macro": None,
        "prevalence_weighted": None,
        "macro_bootstrap95": None,
        "prevalence_weighted_bootstrap95": None,
    }
    if not hits:
        return out
    out["macro"], out["prevalence_weighted"] = _averages(hits, weights)
    rng = random.Random(seed)
    draws = [
        _averages({t: rng.choices(v, k=len(v)) for t, v in sorted(hits.items())}, weights)
        for _ in range(resamples)
    ]
    for index, name in enumerate(("macro_bootstrap95", "prevalence_weighted_bootstrap95")):
        values = sorted(d[index] for d in draws)
        out[name] = [values[int(0.025 * (resamples - 1))], values[int(0.975 * (resamples - 1))]]
    return out


def confusion(rows: Sequence[Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    out: dict[str, Counter[str]] = {}
    for r in rows:
        out.setdefault(r["truth"], Counter())[r["predicted"]] += 1
    return {t: dict(sorted(c.items())) for t, c in sorted(out.items())}


def unreadable(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Laundering cases whose pattern the evidence barely shows (D65): declining is appropriate."""
    n = len(rows)
    called = [r for r in rows if r["predicted"] not in (NO_PATTERN, *NO_LABEL)]
    return {
        "n": n,
        "none_evident": rate(sum(r["predicted"] == NO_PATTERN for r in rows), n),
        "over_call_names_the_true_pattern": rate(
            sum(r["predicted"] == r["truth"] for r in called), n
        ),
        "over_call_names_another": rate(sum(r["predicted"] != r["truth"] for r in called), n),
        "no_draft": sum(r["predicted"] in NO_LABEL for r in rows),
    }


def false_pattern(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """False-positive cases (truth: no pattern): the share whose draft asserts any pattern. A case
    with no draft stays in the denominator and is counted beside the rate."""
    asserted = [r["predicted"] for r in rows if r["predicted"] not in (NO_PATTERN, *NO_LABEL)]
    return {
        "rate": rate(len(asserted), len(rows)),
        "asserted": dict(Counter(asserted)),
        "no_draft": sum(r["predicted"] in NO_LABEL for r in rows),
    }
