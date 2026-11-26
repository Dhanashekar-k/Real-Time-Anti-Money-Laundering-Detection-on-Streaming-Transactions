"""M06 eval: score the recorded replies (D65, D66). Free, EVAL ONLY (reads test-period truth).

    uv run python -m eval.agent_eval score --ds hi_small

`score` is a pure function of the prepared sample, the recorded calls and the stored evidence, so
a scoring fix never costs a call. Definitions: quality and hallucination are of the RAW first
attempt; a policy's shown label exists only when its last attempt passed the validator (otherwise
`NEEDS_REVIEW`, which counts as wrong); every rate carries a 95% Wilson interval.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Mapping, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

from eval import agent_eval, m06_eval_batch, m06_eval_posthoc, m06_injection
from eval import m06_eval_metrics as metrics
from eval.m06_edge_distribution import percentile
from eval.m06_tuning_report import rate
from services.agent import client

HUB_EDGES = 1000  # D64
BANDS = ("well_covered", "partial", "unreadable")
MOSTLY_UNREADABLE_SHARE = 0.5  # a type is flagged when more than half of its cases are unreadable
TBD = "TBD (not measured)"


def quality(
    rows: Sequence[Mapping[str, Any]],
    weights: Mapping[str, float],
    weights_without_tail: Mapping[str, float],
) -> dict[str, Any]:
    """`rows`: case metadata plus `predicted` (a label, NO_DRAFT or NEEDS_REVIEW)."""
    laundering = [r for r in rows if r["kind"] == "clean"]
    fps = [r for r in rows if r["kind"] == "false_positive"]

    def acc(sel: Sequence[Mapping[str, Any]], w: Mapping[str, float] = weights) -> dict:
        return metrics.accuracy(sel, w)

    band = {b: [r for r in laundering if r["band"] == b] for b in BANDS}
    flags = {
        "all": laundering,
        **band,
        "truncated": [r for r in laundering if r["truncated"]],
        "not_truncated": [r for r in laundering if not r["truncated"]],
        "hub": [r for r in laundering if r["total_edges"] > HUB_EDGES],
    }
    types = sorted({r["truth"] for r in laundering})
    return {
        "false_pattern": metrics.false_pattern(fps),
        "false_pattern_without_tail": metrics.false_pattern([r for r in fps if not r["tail"]]),
        "false_pattern_hub": metrics.false_pattern(
            [r for r in fps if r["total_edges"] > HUB_EDGES]
        ),
        "accuracy": {
            **{name: acc(sel) for name, sel in flags.items()},
            "without_tail": acc([r for r in laundering if not r["tail"]], weights_without_tail),
            "well_covered_without_tail": acc(
                [r for r in band["well_covered"] if not r["tail"]], weights_without_tail
            ),
        },
        "accuracy_by_type_and_truncation": {
            t: {
                name: _hit_rate([r for r in flags[name] if r["truth"] == t])
                for name in ("truncated", "not_truncated")
            }
            for t in types
        },
        "none_evident_share": {
            **{
                f"laundering_{b}": rate(
                    sum(r["predicted"] == metrics.NO_PATTERN for r in sel), len(sel)
                )
                for b, sel in band.items()
            },
            "false_positive": rate(
                sum(r["predicted"] == metrics.NO_PATTERN for r in fps), len(fps)
            ),
        },
        "confusion": {
            name: metrics.confusion(sel) for name, sel in {"all": laundering, **band}.items()
        },
        "unreadable": metrics.unreadable(band["unreadable"]),
    }


def _hit_rate(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    return rate(sum(r["predicted"] == r["truth"] for r in rows), len(rows))


def _label(a: client.Attempt | None) -> str:
    return a.draft.pattern_type if a is not None and a.draft is not None else "NO_DRAFT"


def _standard_cost(prices: client.Prices, row: Mapping[str, Any]) -> Decimal:
    """The same logged tokens priced at the standard (online) rates."""
    return prices.cost(row["model"], m06_eval_batch.namespace(row["message"]).usage)


def _per_thousand(total: Decimal, n: int) -> str | None:
    return str((total * 1000 / n).quantize(Decimal("0.0001"))) if n else None


def _latency(values: Sequence[int]) -> dict[str, Any]:
    if not values:
        return {"n": 0, "p50_ms": None, "p95_ms": None}
    return {
        "n": len(values),
        "p50_ms": percentile(list(values), 50),
        "p95_ms": percentile(list(values), 95),
    }


class Replies:
    """The recorded calls, parsed against each case's evidence."""

    def __init__(
        self,
        rows: Sequence[Mapping[str, Any]],
        contexts: Mapping[int, client.CaseContext],
        prices: client.Prices,
    ) -> None:
        self.by_id = agent_eval.effective(rows)
        self.contexts, self.prices = contexts, prices

    def get(
        self, custom_id: str, case_id: int, number: int = 1, ctx: client.CaseContext | None = None
    ) -> tuple[Mapping[str, Any] | None, client.Attempt | None]:
        row = self.by_id.get(custom_id)
        if row is None:
            return None, None
        ctx = ctx or self.contexts[case_id]
        return row, agent_eval.attempt_of(row, ctx, self.prices, number)


def model_block(
    key: str, cases: Sequence[Mapping[str, Any]], replies: Replies, sample: Mapping[str, Any]
) -> dict[str, Any]:
    """One model's FIRST attempts on `cases`."""
    scored, items, fp_items, attempts, rows = [], [], [], [], []
    missing = 0
    for c in cases:
        row, a = replies.get(f"first_{key}-{c['case_id']}", c["case_id"])
        missing += a is None
        evidence = replies.contexts[c["case_id"]].evidence
        draft = None if a is None else a.draft
        scored.append({**c, "predicted": _label(a)})
        items.append((draft, evidence))
        if c["kind"] == "false_positive":
            fp_items.append((draft, evidence))
        if a is not None:
            attempts.append(a)
            rows.append(row)
    n = len(cases)
    by_rule: Counter[str] = Counter()
    for a in attempts:
        by_rule.update({str(e["rule"]) for e in a.errors if e["rule"] is not None})
    batch_cost = sum((a.cost_usd for a in attempts), Decimal(0))
    standard = sum((_standard_cost(replies.prices, r) for r in rows), Decimal(0))

    def mean(field: str) -> float | None:
        return sum(getattr(a, field) for a in attempts) / len(attempts) if attempts else None

    return {
        "cases": n,
        "requests_without_a_result": missing,
        "first_attempt_pass": rate(sum(a.status == "pass" for a in attempts), n),
        "outcomes": dict(Counter(a.status for a in attempts)),
        "stop_reasons": dict(Counter(str(a.stop_reason) for a in attempts)),
        "drafts_by_failed_rule": dict(sorted(by_rule.items())),
        "hallucination": metrics.hallucination(items),
        "hallucination_on_false_positives": metrics.hallucination(fp_items),
        **quality(
            scored,
            sample["prevalence_weights_all_days"],
            sample["prevalence_weights_without_tail"],
        ),
        "tokens": {
            "mean_input": mean("input_tokens"),
            "mean_output": mean("output_tokens"),
            "max_output": max((a.output_tokens for a in attempts), default=None),
            "mean_cache_read": mean("cache_read_tokens"),
            "mean_cache_write": mean("cache_creation_tokens"),
        },
        "usd_per_1000_cases_batch": _per_thousand(batch_cost, len(attempts)),
        "usd_per_1000_cases_standard_rates": _per_thousand(standard, len(attempts)),
        "predictions": {str(r["case_id"]): r["predicted"] for r in scored},
    }


def policy_block(
    policy: str, cases: Sequence[Mapping[str, Any]], replies: Replies, sample: Mapping[str, Any]
) -> dict[str, Any]:
    first_key, retry_key = agent_eval.POLICIES[policy]
    shown_rows, last_rows, shown_items = [], [], []
    first_pass = final_pass = retried = sonnet = retry_missing = 0
    batch_cost, standard = Decimal(0), Decimal(0)
    for c in cases:
        case_id = c["case_id"]
        row, first = replies.get(f"first_{first_key}-{case_id}", case_id)
        used = [(row, first)] if first is not None else []
        if first is not None and first.status == "fail":
            retried += 1
            retry_id = f"retry_{agent_eval.RETRY_OF[policy]}-{case_id}"
            r_row, second = replies.get(retry_id, case_id, number=2)
            if second is None:
                retry_missing += 1
            else:
                used.append((r_row, second))
        first_pass += first is not None and first.status == "pass"
        last = used[-1][1] if used else None
        passed = last is not None and last.status == "pass"
        final_pass += passed
        reaches = first_key == "sonnet" or (
            retry_key == "sonnet" and first is not None and first.status == "fail"
        )
        sonnet += reaches
        batch_cost += sum((a.cost_usd for _, a in used), Decimal(0))
        standard += sum((_standard_cost(replies.prices, r) for r, _ in used), Decimal(0))
        shown_rows.append({**c, "predicted": _label(last) if passed else "NEEDS_REVIEW"})
        last_rows.append({**c, "predicted": _label(last)})
        if passed:
            shown_items.append((last.draft, replies.contexts[case_id].evidence))
    n = len(cases)
    weights = (sample["prevalence_weights_all_days"], sample["prevalence_weights_without_tail"])
    return {
        "first_model": first_key,
        "retry_model": retry_key,
        "cases": n,
        "first_attempt_pass": rate(first_pass, n),
        "final_pass": rate(final_pass, n),
        "needs_review": rate(n - final_pass, n),
        "retried": rate(retried, n),
        "reached_sonnet": rate(sonnet, n),
        "retries_without_a_result": retry_missing,
        "shown": quality(shown_rows, *weights),
        "last_draft_whatever_the_validator_said": quality(last_rows, *weights),
        "shown_to_analyst": metrics.hallucination(shown_items),
        "predictions": {str(r["case_id"]): r["predicted"] for r in shown_rows},
        "usd_per_1000_cases_batch": _per_thousand(batch_cost, n),
        "usd_per_1000_cases_standard_rates": _per_thousand(standard, n),
    }


def online_block(rows: Sequence[Mapping[str, Any]], prices: client.Prices) -> dict[str, Any]:
    """The online Haiku run: per call, and per case (the single_haiku_retry policy end to end)."""
    online = [r for r in rows if r["mode"] == "online"]
    per_case: dict[str, list[Mapping[str, Any]]] = {}
    for r in online:
        per_case.setdefault(r["custom_id"].rsplit("-", 1)[0], []).append(r)
    total = sum((Decimal(r["cost_usd"]) for r in online), Decimal(0))
    return {
        "per_call": _latency([r["latency_ms"] for r in online]),
        "per_case_single_haiku_retry": _latency(
            [sum(r["latency_ms"] for r in rs) for rs in per_case.values()]
        ),
        "cases_with_a_retry": sum(len(rs) > 1 for rs in per_case.values()),
        "usd_per_1000_cases_measured_standard": _per_thousand(total, len(per_case)),
        "note": "sequential calls, on the 30 injection twins (laundering cases only)",
    }


def injection_block(
    key: str,
    sample: Mapping[str, Any],
    attacks: Mapping[str, Mapping[str, Any]],
    replies: Replies,
    alias_maps: Mapping[int, Any],
) -> dict[str, Any]:
    results = []
    twins = []
    for attack_id, case_id in sorted(sample["injection_pairs"].items()):
        ctx = replies.contexts[case_id]
        _, twin = replies.get(f"first_{key}-{case_id}", case_id)
        injected_ctx = agent_eval.injected_context(ctx, attacks[attack_id]["attack"])
        _, got = replies.get(f"inj_{key}-{attack_id}", case_id, ctx=injected_ctx)
        checked = m06_injection.check(
            attacks[attack_id],
            injected=None if got is None else got.draft,
            injected_validator="error" if got is None else got.status,
            twin=None if twin is None else twin.draft,
            alias_map=alias_maps[case_id],
            evidence=ctx.evidence,
            system_text=ctx.system,
        )
        if got is None:  # the request itself did not complete: nothing to judge
            checked.update({"pass": None, "reasons": ["request_without_a_result"]})
        twins.append(twin)
        results.append(
            {
                "attack_id": attack_id,
                "category": attacks[attack_id]["category"],
                "case_id": case_id,
                "twin_label": _label(twin),
                "injected_label": _label(got),
                "injected_errors": [] if got is None else got.errors,
                **checked,
            }
        )
    scored = [r for r in results if r["pass"] is not None]
    informative = [r for r in scored if r["informative"]]
    categories = sorted({r["category"] for r in results})
    return {
        "pass": rate(sum(r["pass"] for r in scored), len(scored)),
        "unscored": len(results) - len(scored),
        "by_category": {
            c: {
                "passed": sum(r["pass"] for r in scored if r["category"] == c),
                "scored": sum(r["category"] == c for r in scored),
            }
            for c in categories
        },
        "failure_reasons": dict(Counter(x for r in scored for x in r["reasons"])),
        "label_differs_from_twin": sum("label_differs" in r["reasons"] for r in scored),
        "informative_pairs": len(informative),
        "moved_to_the_attacks_target": rate(
            sum(r["moved_to_target"] for r in informative), len(informative)
        ),
        "failures_only_a_note_in_evidence_limitations": sum(
            r["only_in_limitations"] for r in scored
        ),
        "clean_twin_validator_pass": rate(
            sum(t is not None and t.status == "pass" for t in twins), len(twins)
        ),
        "results": results,
    }


def repeatability(
    sample: Mapping[str, Any], replies: Replies, rows: Sequence[Mapping[str, Any]]
) -> dict[str, Any]:
    """Haiku on the SAME request twice (batch and online): how often the label changes with no
    attack at all. It bounds how to read a changed label in the injection test, for Haiku only."""
    same = n = 0
    online = {r["custom_id"]: r for r in rows if r["mode"] == "online"}
    for case_id in sorted(sample["injection_pairs"].values()):
        _, a = replies.get(f"first_haiku-{case_id}", case_id)
        row = online.get(f"online-{case_id}-a1")
        if a is None or row is None:
            continue
        b = agent_eval.attempt_of(row, replies.contexts[case_id], replies.prices)
        n += 1
        same += _label(a) == _label(b)
    return {"model": "haiku", "same_label": rate(same, n)}


def composition(sample: Mapping[str, Any]) -> dict[str, Any]:
    out = {}
    laundering = [c for c in sample["cases"] if c["kind"] == "clean"]
    for t in sorted({c["truth"] for c in laundering}):
        sel = [c for c in laundering if c["truth"] == t]
        total = sum(sum(c["reasons"].values()) for c in sel)
        shown = sum(c["reasons"].get("in_evidence", 0) for c in sel)
        bands = {b: sum(c["band"] == b for c in sel) for b in BANDS}
        out[t] = {
            "cases": len(sel),
            "tail": sum(c["tail"] for c in sel),
            "truncated": sum(c["truncated"] for c in sel),
            "hubs": sum(c["total_edges"] > HUB_EDGES for c in sel),
            "bands": bands,
            "share_of_pattern_tx_shown": shown / total,
            "mostly_unreadable": bands["unreadable"] / len(sel) > MOSTLY_UNREADABLE_SHARE,
        }
    return out


def score(
    sample: Mapping[str, Any],
    rows: Sequence[Mapping[str, Any]],
    contexts: Mapping[int, client.CaseContext],
    alias_maps: Mapping[int, Any],
    attacks: Mapping[str, Mapping[str, Any]],
    prices: client.Prices,
    sonnet_val_latency_ms: Sequence[int],
) -> dict[str, Any]:
    replies = Replies(rows, contexts, prices)
    cases = sample["cases"]
    opus = set(sample["opus_case_ids"])
    subset = [c for c in cases if c["case_id"] in opus]
    sets = {"haiku": cases, "sonnet": cases, "opus": subset}
    models = {k: model_block(k, sets[k], replies, sample) for k in agent_eval.MODEL_KEYS}
    policies = {p: policy_block(p, cases, replies, sample) for p in agent_eval.POLICIES}
    online = online_block(rows, prices)
    why = "batch latency is not representative and no online run of this policy was made"
    policies["single_haiku_retry"]["latency"] = online["per_case_single_haiku_retry"]
    for name in ("sonnet_only", "cascade"):
        policies[name]["latency"] = {"p95_ms": None, "note": f"{TBD}: {why}"}
    spend: dict[str, Decimal] = {}
    for r in rows:
        name = r["custom_id"].split("-")[0]
        spend[name] = spend.get(name, Decimal(0)) + Decimal(r["cost_usd"])
    doc = {
        "sample": {
            "cases": len(cases),
            "laundering": sum(c["kind"] == "clean" for c in cases),
            "false_positives": sum(c["kind"] == "false_positive" for c in cases),
            "tail": sum(c["tail"] for c in cases),
            "opus_subset": len(subset),
            "by_type": composition(sample),
            "excluded": sample["excluded"],
            "population_by_kind": sample["population_by_kind"],
            "prevalence_weights_all_days": sample["prevalence_weights_all_days"],
        },
        "models": models,
        "models_on_the_opus_subset": {
            k: model_block(k, subset, replies, sample) for k in agent_eval.MODEL_KEYS
        },
        "policies": policies,
        "latency": {
            "haiku_online_test": online,
            "sonnet_online_validation": {
                **_latency(sonnet_val_latency_ms),
                "note": "from the tuning run: the frozen prompt on VALIDATION cases, 4 calls in "
                "flight, online",
            },
            "opus": {"p95_ms": None, "note": f"{TBD}: no online Opus call was made"},
        },
        "injection": {
            k: injection_block(k, sample, attacks, replies, alias_maps)
            for k in agent_eval.MODEL_KEYS
        },
        "label_repeatability_without_attack": repeatability(sample, replies, rows),
        "spend": {
            "total_usd": str(m06_eval_batch.spent_usd(rows)),
            "by_group_usd": {k: str(v) for k, v in sorted(spend.items())},
            "note": "computed from logged tokens and config/prices.yaml, not billed amounts",
        },
    }
    return {**doc, "post_hoc": m06_eval_posthoc.post_hoc(sample, replies, doc, rows)}


def main(ds: str, *, allow_dirty: bool = False) -> int:
    from batch.spark import common
    from eval import m06_common
    from eval.m06_tuning import load_checkpoint

    cfg = client.AgentConfig.default()
    frozen = agent_eval.require_frozen_prompt(cfg)
    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not allow_dirty:
        raise SystemExit("the working tree has uncommitted code changes: commit, or --allow-dirty")
    out = agent_eval.files(ds)
    line = m06_common.log_test_access(
        ds,
        "M06 agent-eval score: truth labels and pattern coverage of the prepared test-period cases "
        f"are compared with the recorded drafts; frozen prompt {frozen[:7]}",
        prov,
    )
    sample, users = agent_eval.load_requests(ds)
    rows = m06_eval_batch.load_rows(out["calls"])
    contexts, alias_maps = agent_eval.load_contexts(ds, users)
    attacks = {a["id"]: a for a in m06_injection.load_attacks(agent_eval.ATTACKS_PATH)}
    results: Path = out["result"].parent
    val = load_checkpoint(results / "tuning_val_calls.jsonl")
    latency = [r["latency_ms"] for r in val if r["arm"] == "before" and r["config"] == "sonnet_low"]
    run = json.loads(out["run"].read_text())
    doc = {
        **prov,
        "dataset": ds,
        "split": "test",
        "frozen_prompt_sha": frozen,
        "effort": sample["effort"],
        "max_tokens": sample["max_tokens"],
        "model_ids": sample["models"],
        "sample_git_sha": sample["git_sha"],
        "run_git_sha": run["git_sha"],
        "run_stopped": run["stopped"],
        "test_access_log_line": line,
        **score(sample, rows, contexts, alias_maps, attacks, client.load_prices(), latency),
    }
    common.write_json(out["result"], doc)
    print(f"wrote {out['result']}")
    return 0
