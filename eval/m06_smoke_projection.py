"""M06: what the 5-case smoke batch is projected to cost, before any paid call.

    uv run python -m eval.m06_smoke_projection --ds hi_small [--cases 20]

Builds the REAL evidence and the REAL user message for a seeded sample of cases of the eval
database (the real Iceberg loader, no API), and measures: prompt sizes in characters, edges and
nodes, how many are truncated, and how long the evidence takes to build. Token counts cannot be
measured without calling the API, so tokens are an ASSUMPTION RANGE (characters per token, output
tokens), recorded as such, and the cost is computed from `config/prices.yaml` for the low and the
high end. The smoke replaces every assumption with a measured token count.

Writes results/M06/<ds>/smoke_projection.json. It reads no label and no pattern.
"""

from __future__ import annotations

import argparse
import math
import random
import statistics
import sys
import time
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

# ASSUMPTIONS, not measurements. Fewer characters per token means more tokens (digits, pipes and
# aliases tokenise densely, and the newer tokenizer yields about 30% more tokens, per the docs).
CHARS_PER_TOKEN = {"low_estimate": 4.0, "high_estimate": 2.5}
# Thinking counts as output. At low effort the draft JSON plus thinking is assumed to land in this
# range; the smoke measures it and sets max_tokens from it.
OUTPUT_TOKENS = {"low_estimate": 500, "high_estimate": 3000}
# (label, model key, number of calls): the smoke of D61, with the optional Haiku medium comparison
SMOKE_CONFIGS = [
    ("haiku_low", "haiku", 5),
    ("haiku_medium_optional", "haiku", 5),
    ("sonnet_low", "sonnet", 5),
    ("opus_low", "opus", 5),
]


def tokens_from_chars(chars: int, chars_per_token: float) -> int:
    return math.ceil(chars / chars_per_token)


def _usage(inp: int, out: int, read: int = 0, write: int = 0) -> Any:
    return SimpleNamespace(
        input_tokens=inp,
        output_tokens=out,
        cache_read_input_tokens=read,
        cache_creation_input_tokens=write,
        cache_creation=None,
    )


def projected_cost(
    prices: Any,
    model: str,
    *,
    system_tokens: int,
    user_tokens: int,
    output_tokens: int,
    n_calls: int,
    cached: bool,
    batch: bool = False,
) -> Decimal:
    """Cost of `n_calls` calls that share one system block. Cached: the first call writes the
    5-minute cache and the others read it (the best case); uncached: every call pays the whole
    prompt as input (the worst case)."""
    if not cached:
        one = prices.cost(model, _usage(system_tokens + user_tokens, output_tokens), batch=batch)
        return one * n_calls
    first = prices.cost(model, _usage(user_tokens, output_tokens, write=system_tokens), batch=batch)
    rest = prices.cost(model, _usage(user_tokens, output_tokens, read=system_tokens), batch=batch)
    return first + rest * (n_calls - 1)


def _spread(values: list[float]) -> dict[str, float]:
    ordered = sorted(values)
    p95 = ordered[min(len(ordered) - 1, math.ceil(0.95 * len(ordered)) - 1)]
    return {
        "min": ordered[0],
        "median": statistics.median(ordered),
        "p95": p95,
        "max": ordered[-1],
    }


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common
    from eval import m06_common
    from services.agent import client, drafts, evidence, prompt
    from services.common import db

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--cases", type=int, default=20)
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")

    name = m06_common.case_db_name(args.ds)
    pool = db.service_pool(dbname=name)
    try:
        with pool.connection() as conn:
            ids = [
                r[0] for r in conn.execute("SELECT case_id FROM cases ORDER BY case_id").fetchall()
            ]
            sample = sorted(random.Random(args.seed).sample(ids, args.cases))
            source = evidence.ArrowTxSource(
                evidence.IcebergDayLoader(evidence.open_lake_table(args.ds))
            )
            rows = []
            for case_id in sample:
                case = evidence.load_case_input(conn, case_id)
                t0 = time.monotonic()
                ev, _ = evidence.build_evidence(case, source)
                build_ms = (time.monotonic() - t0) * 1000
                alerts, total = drafts.load_alert_summaries(conn, case_id)
                user = prompt.render_user(ev, alerts, total)
                rows.append(
                    {
                        "case_id": case_id,
                        "edges": len(ev.edges),
                        "nodes": len(ev.nodes),
                        "truncated": ev.truncated,
                        "alerts": total,
                        "user_chars": len(user),
                        "evidence_build_ms": round(build_ms, 1),
                    }
                )
                print(rows[-1], flush=True)
    finally:
        pool.close()

    system_chars = len(prompt.system_text())
    prices = client.load_prices()
    cfg = client.AgentConfig.default()
    user_chars = [r["user_chars"] for r in rows]
    projection: dict[str, Any] = {}
    for label, key, n_calls in SMOKE_CONFIGS:
        model = cfg.models[key]
        entry: dict[str, Any] = {"model": model, "calls": n_calls}
        for mode, batch in (("standard", False), ("batch_api", True)):
            costs = {}
            for end, cached in (("low_estimate", True), ("high_estimate", False)):
                cpt = CHARS_PER_TOKEN[end]
                costs[end] = str(
                    projected_cost(
                        prices,
                        model,
                        system_tokens=tokens_from_chars(system_chars, cpt),
                        user_tokens=tokens_from_chars(int(statistics.median(user_chars)), cpt),
                        output_tokens=OUTPUT_TOKENS[end],
                        n_calls=n_calls,
                        cached=cached,
                        batch=batch,
                    )
                )
            entry[mode] = costs
        projection[label] = entry
    totals = {
        mode: {
            end: str(sum((Decimal(v[mode][end]) for v in projection.values()), Decimal(0)))
            for end in ("low_estimate", "high_estimate")
        }
        for mode in ("standard", "batch_api")
    }
    doc = {
        **prov,
        "dataset": args.ds,
        "database": name,
        "sample": {"seed": args.seed, "n": len(sample), "case_ids": sample},
        "measured": {
            "system_prompt_chars": system_chars,
            "user_message_chars": _spread([float(c) for c in user_chars]),
            "edges": _spread([float(r["edges"]) for r in rows]),
            "nodes": _spread([float(r["nodes"]) for r in rows]),
            "truncated_cases": sum(1 for r in rows if r["truncated"]),
            "evidence_build_ms": _spread([r["evidence_build_ms"] for r in rows]),
            "evidence_build_ms_first_case_cold": rows[0]["evidence_build_ms"],
        },
        "assumptions_not_measured": {
            "chars_per_token": CHARS_PER_TOKEN,
            "output_tokens_per_call": OUTPUT_TOKENS,
            "low_estimate": "prompt caching works (one cache write, then reads), few tokens",
            "high_estimate": "no caching, many tokens",
            "prices": "config/prices.yaml (D61, from the vendor page; not measured)",
            "note": "Token counts need the API; the smoke replaces every assumption here.",
        },
        "smoke_cases_per_model": 5,
        "projection_usd": projection,
        "total_usd": totals,
        "rows": rows,
    }
    dst = common.ROOT / "results" / "M06" / args.ds / "smoke_projection.json"
    common.write_json(dst, doc)
    print(f"wrote {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
