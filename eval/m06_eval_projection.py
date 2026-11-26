"""M06: what the 200-case eval is projected to cost, from the smoke's MEASURED tokens.

    uv run python -m eval.m06_eval_projection --ds hi_small

Reads results/M06/<ds>/smoke_val.json (API-reported tokens) and config/prices.yaml, and writes
results/M06/<ds>/eval_cost_projection.json. It is a PROJECTION: the token means come from five
cases per config, Opus was not run (its tokens are ASSUMED equal to Sonnet's), the retry share from
five calls is not a rate, and the dollar figures are computed from the price file, not billed
amounts. No API is called.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

ERROR_LIST_TOKENS = 300  # ASSUMPTION: the validator's error list appended on a retry
CASES, OPUS_CASES, ONLINE_CASES, INJECTION_CASES = 200, 60, 50, 30  # M06 §6, v2.4, D61


@dataclass(frozen=True)
class Measured:
    calls: int
    mean_input: int  # uncached input tokens
    mean_output: int
    max_output: int
    prefix: int  # the cached system prefix
    fail_share: Decimal  # first attempts the validator rejected


def measured(calls: Sequence[Mapping[str, Any]], config: str) -> Measured:
    sel = [c for c in calls if c["config"] == config]
    return Measured(
        calls=len(sel),
        mean_input=round(statistics.mean(c["input_tokens"] for c in sel)),
        mean_output=round(statistics.mean(c["output_tokens"] for c in sel)),
        max_output=max(c["output_tokens"] for c in sel),
        prefix=max(c["cache_read_tokens"] + c["cache_creation_tokens"] for c in sel),
        fail_share=Decimal(sum(c["validator"] == "fail" for c in sel)) / Decimal(len(sel)),
    )


def call_cost(
    prices: Any, model: str, inp: int, out: int, prefix: int, *, cache: str, batch: bool
) -> Decimal:
    """`cache`: "read" (the prefix is a cache hit) or "write" (every call pays the 5-min write)."""
    usage = SimpleNamespace(
        input_tokens=inp,
        output_tokens=out,
        cache_read_input_tokens=prefix if cache == "read" else 0,
        cache_creation_input_tokens=prefix if cache == "write" else 0,
        cache_creation=None,
    )
    return prices.cost(model, usage, batch=batch)


def retry_cost(
    prices: Any, model: str, inp: int, out: int, prefix: int, *, cache: str, batch: bool
) -> Decimal:
    """The second call resends the first reply and adds the error list, then writes a new draft."""
    return call_cost(
        prices, model, inp + out + ERROR_LIST_TOKENS, out, prefix, cache=cache, batch=batch
    )


def _scenario(
    prices: Any, ms: Mapping[str, Measured], models: Mapping[str, str], *, high: bool
) -> dict:
    cache = "write" if high else "read"
    lines: dict[str, dict[str, Any]] = {}
    # model key -> the smoke config whose tokens stand for it (Opus: ASSUMED equal to Sonnet)
    tokens = {"haiku": ms["haiku_low"], "sonnet": ms["sonnet_low"], "opus": ms["sonnet_low"]}

    def add(name: str, key: str, n: int, *, batch: bool, retry_from: str | None = None) -> None:
        src = tokens[retry_from or key]
        out = src.max_output if high else src.mean_output
        fn = retry_cost if retry_from else call_cost
        each = fn(prices, models[key], src.mean_input, out, src.prefix, cache=cache, batch=batch)
        lines[name] = {"model": models[key], "calls": n, "batch": batch, "usd": str(each * n)}

    def retries(key: str, cases: int) -> int:
        return cases if high else int(tokens[key].fail_share * cases)

    add("haiku_first_200", "haiku", CASES, batch=True)
    add("sonnet_first_200", "sonnet", CASES, batch=True)
    add("opus_first_60", "opus", OPUS_CASES, batch=True)
    add("policy_haiku_retry", "haiku", retries("haiku", CASES), batch=True, retry_from="haiku")
    add(
        "policy_cascade_sonnet_retry",
        "sonnet",
        retries("haiku", CASES),
        batch=True,
        retry_from="haiku",
    )
    add("policy_sonnet_retry", "sonnet", retries("sonnet", CASES), batch=True, retry_from="sonnet")
    add("opus_retry", "opus", retries("opus", OPUS_CASES), batch=True, retry_from="opus")
    add("haiku_online_50_latency", "haiku", ONLINE_CASES, batch=False)
    for key in ("haiku", "sonnet", "opus"):
        add(f"injection_30_{key}", key, INJECTION_CASES, batch=True)
    return {
        "lines": lines,
        "total_usd": str(sum((Decimal(v["usd"]) for v in lines.values()), Decimal(0))),
    }


def project(prices: Any, smoke: Mapping[str, Any], models: Mapping[str, str]) -> dict[str, Any]:
    calls = smoke["calls"]
    ms = {c: measured(calls, c) for c in ("haiku_low", "haiku_medium", "sonnet_low")}

    def each(config: str, key: str) -> Decimal:
        m = ms[config]
        return call_cost(
            prices, models[key], m.mean_input, m.mean_output, m.prefix, cache="read", batch=False
        )

    low = ms["haiku_low"]
    extra = each("haiku_medium", "haiku") - each("haiku_low", "haiku")
    escalation = retry_cost(
        prices,
        models["sonnet"],
        low.mean_input,
        low.mean_output,
        low.prefix,
        cache="read",
        batch=False,
    )
    ratios = [c["user_chars"] / c["input_tokens"] for c in calls]
    return {
        "measured_per_config": {
            k: {**asdict(v), "fail_share": str(v.fail_share)} for k, v in ms.items()
        },
        "user_chars_per_uncached_input_token": {"min": min(ratios), "max": max(ratios)},
        "max_tokens_check": {
            "calls_stopped_by_max_tokens": sum(c["stop_reason"] == "max_tokens" for c in calls),
            "max_output_tokens": {k: v.max_output for k, v in ms.items()},
            "max_output_times_1_5": {k: round(v.max_output * 1.5) for k, v in ms.items()},
        },
        "usd_per_1000_cases_first_attempt_standard_warm_cache": {
            "haiku_low": str(each("haiku_low", "haiku") * 1000),
            "haiku_medium": str(each("haiku_medium", "haiku") * 1000),
            "sonnet_low": str(each("sonnet_low", "sonnet") * 1000),
        },
        "haiku_medium_break_even": {
            "extra_usd_per_case": str(extra),
            "sonnet_retry_usd": str(escalation),
            "escalation_share_drop_needed": str((extra / escalation).quantize(Decimal("0.0001"))),
            "meaning": "in the cascade, medium pays for itself if it lowers the share of "
            "cases that escalate to Sonnet by at least this much",
        },
        "scenarios": {
            "low": _scenario(prices, ms, models, high=False),
            "high": _scenario(prices, ms, models, high=True),
        },
        "assumptions_not_measured": {
            "low": "prefix always a cache hit; retry share = the smoke's validator-fail share (5 "
            "calls, not a rate); mean output tokens",
            "high": "every call writes the 5-minute cache; every case retries; the largest output "
            "tokens observed in the smoke",
            "opus": "never run: tokens assumed equal to Sonnet low",
            "error_list_tokens": ERROR_LIST_TOKENS,
            "injection": "30 batch calls per model, priced like ordinary cases",
            "not_included": [
                "tool-use variant (v2.3): TBD (not measured)",
                "optional unpatterned bucket",
            ],
            "dollars": "computed from config/prices.yaml, not billed amounts",
        },
    }


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common
    from services.agent import client

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    prov = common.provenance()
    if prov["git_dirty"] and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    results = common.ROOT / "results" / "M06" / args.ds
    smoke = json.loads((results / "smoke_val.json").read_text())
    cfg = client.AgentConfig.default()
    doc = {
        **prov,
        "dataset": args.ds,
        "source": "smoke_val.json",
        "source_git_sha": smoke["git_sha"],
        **project(client.load_prices(), smoke, cfg.models),
    }
    dst = results / "eval_cost_projection.json"
    common.write_json(dst, doc)
    print(json.dumps({k: v for k, v in doc.items() if k != "assumptions_not_measured"}, indent=1))
    print(f"wrote {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
