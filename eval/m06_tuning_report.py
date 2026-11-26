"""M06: score the prompt-tuning run with the definitions pre-registered in D65. No API call.

    uv run python -m eval.m06_tuning_report --ds hi_small

Reads results/M06/<ds>/tuning_val_run.json and tuning_val_calls.jsonl and writes tuning_val.json:
per (prompt, config) the correct well-covered cases (first-attempt label; no draft is wrong), the
false-pattern (over-call) count on false positives, the first-attempt validator outcome by rule,
tokens, latency and cost; before/after and Haiku low/medium as paired comparisons (discordant
pairs, exact two-sided McNemar p); the pre-registered freeze rule; and the cascade arithmetic.
Rates carry a 95% Wilson interval. Validation cases: a tuning measurement, not the eval.
"""

from __future__ import annotations

import argparse
import json
import math
import statistics
import sys
from collections import Counter
from collections.abc import Mapping, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

Z95 = 1.959963984540054
CONFIG_NAMES = ("haiku_low", "haiku_medium", "sonnet_low")


def wilson(k: int, n: int, z: float = Z95) -> tuple[float, float] | None:
    if n == 0:
        return None
    p = k / n
    centre = (p + z * z / (2 * n)) / (1 + z * z / n)
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return max(0.0, centre - half), min(1.0, centre + half)


def rate(k: int, n: int) -> dict[str, Any]:
    return {"k": k, "n": n, "rate": k / n if n else None, "wilson95": wilson(k, n)}


def mcnemar_exact(only_first: int, only_second: int) -> float:
    """Two-sided exact binomial test on the discordant pairs."""
    n = only_first + only_second
    if n == 0:
        return 1.0
    tail = sum(math.comb(n, i) for i in range(min(only_first, only_second) + 1)) / 2**n
    return min(1.0, 2 * tail)


def label_of(row: Mapping[str, Any]) -> str:
    return row["draft"]["pattern_type"] if row["draft"] else "NO_DRAFT"


def is_correct(row: Mapping[str, Any]) -> bool:
    return label_of(row) == row["truth_label"]


def is_over_call(row: Mapping[str, Any]) -> bool:
    return label_of(row) not in ("NONE_EVIDENT", "NO_DRAFT")


def score(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """One (prompt, config): `rows` carry kind, truth_label, draft and the validator outcome."""
    well = [r for r in rows if r["kind"] == "clean"]
    fps = [r for r in rows if r["kind"] == "false_positive"]
    by_type: dict[str, dict[str, int]] = {}
    confusion: dict[str, Counter[str]] = {}
    for r in well:
        entry = by_type.setdefault(r["truth_label"], {"n": 0, "correct": 0})
        entry["n"] += 1
        entry["correct"] += is_correct(r)
        confusion.setdefault(r["truth_label"], Counter())[label_of(r)] += 1
    correct = sum(is_correct(r) for r in well)
    with_draft = sum(r["draft"] is not None for r in fps)
    over = [label_of(r) for r in fps if is_over_call(r)]
    return {
        "well_covered": {
            "n": len(well),
            "correct": correct,
            "accuracy": rate(correct, len(well)),
            "by_type": by_type,
            "confusion": {k: dict(v) for k, v in sorted(confusion.items())},
        },
        "false_positive": {
            "n": len(fps),
            "with_draft": with_draft,
            "no_draft": len(fps) - with_draft,
            "over_call": len(over),
            "over_call_rate": rate(len(over), len(fps)),
            "over_called_as": dict(Counter(over)),
        },
    }


def validator_block(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    n = len(rows)
    by_rule: Counter[str] = Counter()
    by_code: Counter[str] = Counter()
    for r in rows:
        for rule in {str(e["rule"]) for e in r["errors"]}:
            by_rule[rule] += 1
        for code in {e["code"] for e in r["errors"]}:
            by_code[code] += 1
    entity = sum(any(e["rule"] in (3, 4, 5, 7) for e in r["errors"]) for r in rows)
    number = sum(any(e["rule"] == 6 for e in r["errors"]) for r in rows)
    return {
        "first_attempt_pass": rate(sum(r["validator"] == "pass" for r in rows), n),
        "outcomes": dict(Counter(r["validator"] for r in rows)),
        "drafts_by_failed_rule": dict(sorted(by_rule.items())),
        "drafts_by_error_code": dict(sorted(by_code.items())),
        "drafts_with_an_ungrounded_tx_account_or_amount": rate(entity, n),
        "drafts_with_a_rule6_error": rate(number, n),
    }


def usage_block(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    cost = sum((Decimal(r["cost_usd"]) for r in rows), Decimal(0))
    return {
        "calls": len(rows),
        "output_tokens_mean": statistics.mean(r["output_tokens"] for r in rows),
        "output_tokens_max": max(r["output_tokens"] for r in rows),
        "input_tokens_mean": statistics.mean(r["input_tokens"] for r in rows),
        "latency_ms_median": statistics.median(r["latency_ms"] for r in rows),
        "stop_reasons": dict(Counter(r["stop_reason"] for r in rows)),
        "cost_usd_total": str(cost),
        "cost_usd_per_call": str((cost / len(rows)).quantize(Decimal("0.000001"))),
    }


def paired(
    first: Mapping[int, Mapping[str, Any]], second: Mapping[int, Mapping[str, Any]]
) -> dict[str, Any]:
    """The same cases under two settings, `first` -> `second`."""
    ids = sorted(set(first) & set(second))
    out: dict[str, Any] = {"cases_paired": len(ids)}
    for name, kind, hit in (
        ("well_covered_correct", "clean", is_correct),
        ("false_positive_over_call", "false_positive", is_over_call),
        ("validator_pass", None, lambda r: r["validator"] == "pass"),
    ):
        sel = [i for i in ids if kind is None or first[i]["kind"] == kind]
        only_first = [i for i in sel if hit(first[i]) and not hit(second[i])]
        only_second = [i for i in sel if hit(second[i]) and not hit(first[i])]
        out[name] = {
            "n": len(sel),
            "first": sum(hit(first[i]) for i in sel),
            "second": sum(hit(second[i]) for i in sel),
            "only_first_case_ids": only_first,
            "only_second_case_ids": only_second,
            "mcnemar_exact_p": mcnemar_exact(len(only_first), len(only_second)),
        }
    return out


def freeze_rule(
    before: Mapping[str, Mapping[str, int]], after: Mapping[str, Mapping[str, int]]
) -> list[str]:
    """D65: the reasons NOT to freeze the tuned prompt; empty means freeze it."""
    reasons = []
    for config in before:
        b, a = before[config], after[config]
        if a["correct"] < b["correct"]:
            reasons.append(f"{config}: correct well-covered fell {b['correct']} -> {a['correct']}")
        if a["over_call"] - b["over_call"] >= 2:
            reasons.append(
                f"{config}: false-pattern count rose {b['over_call']} -> {a['over_call']}"
            )
    return reasons


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common
    from eval import m06_eval_projection as proj
    from eval.m06_tuning import ARMS, load_checkpoint
    from services.agent import client

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    prov = common.provenance()
    if prov["git_dirty"] and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    results = common.ROOT / "results" / "M06" / args.ds
    run = json.loads((results / "tuning_val_run.json").read_text())
    rows = load_checkpoint(results / "tuning_val_calls.jsonl")
    if len(rows) != run["planned_calls"]:
        raise SystemExit(f"incomplete: {len(rows)} of {run['planned_calls']} calls recorded")
    for r in rows:
        meta = run["cases"][str(r["case_id"])]
        r.update({k: meta[k] for k in ("kind", "truth_label", "coverage", "truncated")})
    cell = {
        (arm, c): {r["case_id"]: r for r in rows if r["arm"] == arm and r["config"] == c}
        for arm in ARMS
        for c in CONFIG_NAMES
    }
    arms = {
        arm: {
            c: {
                **score(list(cell[arm, c].values())),
                "validator": validator_block(list(cell[arm, c].values())),
                "usage": usage_block(list(cell[arm, c].values())),
                "well_covered_by_truncation": {
                    str(flag): rate(
                        sum(is_correct(r) for r in cell[arm, c].values()
                            if r["kind"] == "clean" and r["truncated"] is flag),
                        sum(r["kind"] == "clean" and r["truncated"] is flag
                            for r in cell[arm, c].values()),
                    )
                    for flag in (True, False)
                },
            }
            for c in CONFIG_NAMES
        }
        for arm in ARMS
    }  # fmt: skip
    small = {
        arm: {
            c: {
                "correct": arms[arm][c]["well_covered"]["correct"],
                "over_call": arms[arm][c]["false_positive"]["over_call"],
            }
            for c in CONFIG_NAMES
        }
        for arm in ARMS
    }
    reasons = freeze_rule(small["before"], small["after"])

    cfg, prices = client.AgentConfig.default(), client.load_prices()
    cascade: dict[str, Any] = {}
    for arm in ARMS:
        low = list(cell[arm, "haiku_low"].values())
        medium = list(cell[arm, "haiku_medium"].values())
        extra = (
            sum((Decimal(r["cost_usd"]) for r in medium), Decimal(0))
            - sum((Decimal(r["cost_usd"]) for r in low), Decimal(0))
        ) / len(low)
        prefix = max(r["cache_read_tokens"] + r["cache_creation_tokens"] for r in low)
        retry = proj.retry_cost(
            prices, cfg.models["sonnet"],
            round(statistics.mean(r["input_tokens"] for r in low)),
            round(statistics.mean(r["output_tokens"] for r in low)),
            prefix, cache="read", batch=False,
        )  # fmt: skip
        fails = {n: sum(r["validator"] == "fail" for r in sel)
                 for n, sel in (("haiku_low", low), ("haiku_medium", medium))}  # fmt: skip
        cascade[arm] = {
            "escalations_validator_fail": fails,
            "cases": len(low),
            "extra_usd_per_case_for_medium": str(extra.quantize(Decimal("0.000001"))),
            "projected_sonnet_retry_usd": str(retry),
            "escalation_share_drop_needed": str((extra / retry).quantize(Decimal("0.0001"))),
            "escalation_share_drop_measured": (fails["haiku_low"] - fails["haiku_medium"])
            / len(low),
            "note": "the cascade escalates only on a validator FAIL; a wrong label that passes is "
            "not escalated",
        }
    doc = {
        **prov,
        "dataset": args.ds,
        "split": "val",
        "source_run_git_sha": run["git_sha"],
        "prompt_blob_sha": run["prompt_blob_sha"],
        "total_cost_usd": run["total_cost_usd"],
        "arms": arms,
        "tuning_effect_before_to_after": {
            c: paired(cell["before", c], cell["after", c]) for c in CONFIG_NAMES
        },
        "haiku_low_to_medium": {
            arm: paired(cell[arm, "haiku_low"], cell[arm, "haiku_medium"]) for arm in ARMS
        },
        "cascade": cascade,
        "freeze_rule": {"reasons_not_to_freeze": reasons, "freeze": not reasons},
        "limits": "validation cases, chosen well covered; the prompt change was designed from "
        "case 458, which is excluded; thresholds and early stopping were chosen on validation",
    }
    dst = results / "tuning_val.json"
    common.write_json(dst, doc)
    for arm in ARMS:
        for c in CONFIG_NAMES:
            a = arms[arm][c]
            print(
                arm, c,
                f"well {a['well_covered']['correct']}/{a['well_covered']['n']}",
                f"fp-over {a['false_positive']['over_call']}/{a['false_positive']['n']}",
                f"validator {a['validator']['first_attempt_pass']['k']}/{a['usage']['calls']}",
                f"${a['usage']['cost_usd_total']}",
            )  # fmt: skip
    print(doc["freeze_rule"])
    print(f"wrote {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
