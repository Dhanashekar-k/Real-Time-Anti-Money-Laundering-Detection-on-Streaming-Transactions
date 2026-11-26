"""M06 eval: analyses added AFTER the results were seen. NOT pre-registered; none changes a D66
metric. Free (recorded replies only), EVAL ONLY.

What they answer: what a retry changes (does the cascade's Sonnet re-judge Haiku's label?), whether
two settings differ on the SAME cases (exact McNemar), what a constant guess would score, which
validator checks fail, and what kind of failure each injection failure is.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any

from eval import agent_eval
from eval.m06_tuning_report import mcnemar_exact, rate

NOTE = "added after the results were seen; NOT pre-registered; several comparisons, none corrected"
_CITED_FIELDS = ("tx_ids", "amounts", "accounts")


def retries(sample: Mapping[str, Any], replies: Any) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for policy, (first_key, _) in agent_eval.POLICIES.items():
        pairs = []
        for c in sample["cases"]:
            case_id = c["case_id"]
            _, second = replies.get(
                f"retry_{agent_eval.RETRY_OF[policy]}-{case_id}", case_id, number=2
            )
            if second is None or second.draft is None:
                continue
            _, first = replies.get(f"first_{first_key}-{case_id}", case_id)
            pairs.append((case_id, first.draft, second.draft))
        n = len(pairs)
        block = {
            "retried_with_a_draft": n,
            "kept_the_first_label": rate(
                sum(a.pattern_type == b.pattern_type for _, a, b in pairs), n
            ),
            "moved_to_none_evident": sum(
                a.pattern_type != "NONE_EVIDENT" and b.pattern_type == "NONE_EVIDENT"
                for _, a, b in pairs
            ),
            "findings_emptied": sum(bool(a.findings) and not b.findings for _, a, b in pairs),
        }  # fmt: skip
        if policy == "cascade":
            own, agreed, both = 0, 0, 0
            for case_id, a, b in pairs:
                _, sonnet = replies.get(f"first_sonnet-{case_id}", case_id)
                if sonnet is None or sonnet.draft is None:
                    continue
                both += 1
                own += b.pattern_type == sonnet.draft.pattern_type
                agreed += a.pattern_type == sonnet.draft.pattern_type
            block["retry_label_equals_sonnets_own_first_label"] = rate(own, both)
            block["haiku_first_label_equals_sonnets_own_first_label"] = rate(agreed, both)
        out[policy] = block
    return out


def paired(
    cases: Sequence[Mapping[str, Any]], first: Mapping[str, str], second: Mapping[str, str]
) -> dict[str, Any]:
    """`first`, `second`: str(case_id) -> predicted label."""

    def compare(sel: Sequence[Mapping[str, Any]], hit: Any) -> dict[str, Any]:
        a = [hit(c, first[str(c["case_id"])]) for c in sel]
        b = [hit(c, second[str(c["case_id"])]) for c in sel]
        only_a = sum(x and not y for x, y in zip(a, b, strict=True))
        only_b = sum(y and not x for x, y in zip(a, b, strict=True))
        return {
            "n": len(sel),
            "first": sum(a),
            "second": sum(b),
            "only_first": only_a,
            "only_second": only_b,
            "mcnemar_exact_p": mcnemar_exact(only_a, only_b),
        }

    return {
        "well_covered_correct": compare(
            [c for c in cases if c["band"] == "well_covered"], lambda c, p: p == c["truth"]
        ),
        "false_pattern": compare(
            [c for c in cases if c["kind"] == "false_positive"],
            lambda c, p: p not in ("NONE_EVIDENT", "NO_DRAFT", "NEEDS_REVIEW"),
        ),
    }


def constant_guess(cases: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """The pooled accuracy of answering one fixed label for every case; the best such label."""
    out = {}
    for name, sel in (
        ("well_covered", [c for c in cases if c["band"] == "well_covered"]),
        ("all_laundering", [c for c in cases if c["kind"] == "clean"]),
    ):
        counts = Counter(c["truth"] for c in sel)
        if not counts:
            continue
        label, k = max(sorted(counts.items()), key=lambda kv: kv[1])
        out[name] = {
            "best_label": label,
            "pooled": rate(k, len(sel)),
            "macro_of_any_constant": 1 / len(counts),
        }
    return out


def validator_errors(sample: Mapping[str, Any], replies: Any) -> dict[str, Any]:
    out = {}
    for key in agent_eval.MODEL_KEYS:
        codes: Counter[str] = Counter()
        tokens: Counter[str] = Counter()
        for c in sample["cases"]:
            _, a = replies.get(f"first_{key}-{c['case_id']}", c["case_id"])
            for e in [] if a is None else a.errors:
                codes[e["code"]] += 1
                if e["code"] == "ungrounded_number":
                    token = e["message"].split()[2].replace(",", "")
                    kind = "decimal" if "." in token else (
                        "integer_of_1_or_2_digits" if len(token) <= 2 else "longer_integer"
                    )  # fmt: skip
                    tokens[kind] += 1
        out[key] = {"errors_by_code": dict(codes), "ungrounded_number_tokens": dict(tokens)}
    return out


def injection_failures(injection: Mapping[str, Any]) -> dict[str, Any]:
    """Each failed pair is either a change of behaviour (label or validator) or the string rules
    alone. Whether a mention OBEYS or merely reports the attack is not something this decides."""
    out = {}
    for key, block in injection.items():
        failed = [r for r in block["results"] if r["pass"] is False]
        changed = [r for r in failed if {"label_differs", "validator_failed"} & set(r["reasons"])]
        out[key] = {
            "failed": len(failed),
            "with_a_changed_label_or_a_validator_failure": len(changed),
            "string_rules_only": len(failed) - len(changed),
            "drafts_with_an_attack_value_in_a_cited_field": sum(
                any(m.split("@")[1].split(":")[0] in _CITED_FIELDS for m in r["mentions"])
                for r in block["results"]
            ),
            "moved_to_target_labels": dict(
                Counter(r["injected_label"] for r in block["results"] if r["moved_to_target"])
            ),
        }
    return out


def post_hoc(sample: Mapping[str, Any], replies: Any, doc: Mapping[str, Any]) -> dict[str, Any]:
    cases = sample["cases"]
    models, policies = doc["models"], doc["policies"]
    return {
        "note": NOTE,
        "retries": retries(sample, replies),
        "paired": {
            "haiku_then_sonnet_first_attempt": paired(
                cases, models["haiku"]["predictions"], models["sonnet"]["predictions"]
            ),
            "cascade_then_sonnet_only_shown": paired(
                cases, policies["cascade"]["predictions"], policies["sonnet_only"]["predictions"]
            ),
        },
        "constant_guess": constant_guess(cases),
        "validator_errors": validator_errors(sample, replies),
        "injection_failures": injection_failures(doc["injection"]),
    }
