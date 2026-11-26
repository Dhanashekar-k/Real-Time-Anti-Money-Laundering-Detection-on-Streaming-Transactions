"""M06: the one prompt-tuning pass, measured on VALIDATION cases (D65). PAID unless --price.

    uv run python -m eval.m06_tuning --ds hi_small --price            # free: the projected cost
    uv run python -m eval.m06_tuning --ds hi_small --spend --max-usd 5

Both system prompts (before = the file at BEFORE_SHA, after = the committed file) draft the SAME
pre-registered cases: 40 well-covered clean val cases (round-robin over the pattern types) and 15
false positives, the 5 smoke cases excluded, with Haiku low, Haiku medium and Sonnet low, one
attempt each. The selection reads labels and coverage, so this lives in `eval/`; the prompts get
the evidence only. Nothing here reads the test period.

Spending: `--spend` is required, and before each call the harness reserves that call's WORST case
(a reply that uses all of `max_tokens`, a cache write) on top of what is spent and what is in
flight, so `--max-usd` cannot be passed. Every finished call is appended to
results/M06/<ds>/tuning_val_calls.jsonl at once; a rerun skips what is there, so nothing is paid
twice. A failed API call is reported and not recorded. Score with `eval.m06_tuning_report`.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import statistics
import subprocess
import sys
from collections.abc import Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from eval import m06_smoke as smoke  # noqa: E402
from services.agent import client  # noqa: E402

BEFORE_SHA = "6d1ff4a"  # the owner's prompt as the smoke used it
PROMPT_PATH = "services/agent/prompts/system_v1.md"
ARMS = ("before", "after")
CONFIGS = smoke.CONFIGS
N_WELL, N_FP, SEED = 40, 15, 0
CHARS_PER_TOKEN_FLOOR = 1.3  # below the smoke's measured 1.46 to 1.50: more tokens, a safe side
INPUT_MARGIN_TOKENS = 4000
MAX_FAILURES_IN_A_ROW = 5


def select_cases(
    cases: Sequence[Mapping[str, Any]],
    band_by_id: Mapping[int, str],
    *,
    exclude: set[int],
    n_well: int = N_WELL,
    n_fp: int = N_FP,
    seed: int = SEED,
) -> tuple[list[int], list[int]]:
    """D65: well-covered clean cases by round-robin over the types in name order (a type that runs
    out is skipped), and false positives drawn at random."""
    rng = random.Random(seed)
    pools: dict[str, list[int]] = {}
    for c in sorted(cases, key=lambda c: c["case_id"]):
        usable = c["case_id"] not in exclude
        if usable and c["kind"] == "clean" and band_by_id.get(c["case_id"]) == "well_covered":
            pools.setdefault(c["label"], []).append(c["case_id"])
    for label in sorted(pools):
        rng.shuffle(pools[label])
    well: list[int] = []
    while len(well) < n_well and any(pools.values()):
        for label in sorted(pools):
            if pools[label] and len(well) < n_well:
                well.append(pools[label].pop())
    fp_pool = sorted(
        c["case_id"] for c in cases if c["kind"] == "false_positive" and c["case_id"] not in exclude
    )
    if len(well) < n_well or len(fp_pool) < n_fp:
        raise SystemExit(f"too few cases: {len(well)} well-covered, {len(fp_pool)} false positives")
    return well, sorted(rng.sample(fp_pool, n_fp))


def interleave(well: Sequence[int], fps: Sequence[int]) -> list[int]:
    """Spread the false positives evenly, so a stopped run still holds both groups."""
    keyed = [((i + 0.5) / len(group), n, case_id)
             for n, group in enumerate((well, fps))
             for i, case_id in enumerate(group)]  # fmt: skip
    return [case_id for _, _, case_id in sorted(keyed)]


def build_plan(
    case_ids: Sequence[int], arms: Sequence[str], configs: Sequence[smoke.SmokeConfig]
) -> list[tuple[int, str, str]]:
    return [(i, arm, c.label) for i in case_ids for arm in arms for c in configs]


def worst_case_usd(
    prices: client.Prices, model: str, ctx: client.CaseContext, cfg: client.AgentConfig
) -> Decimal:
    usage = SimpleNamespace(
        input_tokens=math.ceil(len(ctx.user) / CHARS_PER_TOKEN_FLOOR) + INPUT_MARGIN_TOKENS,
        output_tokens=cfg.max_tokens,
        cache_read_input_tokens=0,
        cache_creation_input_tokens=math.ceil(len(ctx.system) / CHARS_PER_TOKEN_FLOOR),
        cache_creation=None,
    )
    return prices.cost(model, usage)


@dataclass
class Outcome:
    rows: list[dict[str, Any]]
    failed: list[dict[str, Any]]
    stopped: str | None


def load_checkpoint(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def run_plan(
    transport: client.Transport,
    prices: client.Prices,
    cfg: client.AgentConfig,
    plan: Sequence[tuple[int, str, str]],
    contexts: Mapping[tuple[int, str], client.CaseContext],
    *,
    checkpoint: Path,
    max_usd: Decimal,
    workers: int = 4,
) -> Outcome:
    by_label = {c.label: c for c in CONFIGS}
    rows = load_checkpoint(checkpoint)
    done = {(r["case_id"], r["arm"], r["config"]) for r in rows}
    pending = [k for k in plan if k not in done]
    spent = sum((Decimal(r["cost_usd"]) for r in rows), Decimal(0))
    failed: list[dict[str, Any]] = []
    in_flight: dict[Future, tuple[tuple[int, str, str], Decimal]] = {}
    stopped: str | None = None
    in_a_row = 0
    checkpoint.parent.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(max_workers=workers) as pool, checkpoint.open("a") as log:
        while pending or in_flight:
            while pending and not stopped and len(in_flight) < workers:
                case_id, arm, label = pending[0]
                config = by_label[label]
                ctx = contexts[(case_id, arm)]
                worst = worst_case_usd(prices, cfg.models[config.model_key], ctx, cfg)
                reserved = sum((w for _, w in in_flight.values()), Decimal(0))
                if spent + reserved + worst > max_usd:
                    if not in_flight:  # nothing left that could free room
                        stopped = f"spent {spent}: the next call could pass the limit {max_usd}"
                    break
                future = pool.submit(smoke.call_row, transport, ctx, prices, cfg, config, case_id)
                in_flight[future] = (pending.pop(0), worst)
            if not in_flight:
                break
            finished, _ = wait(in_flight, return_when=FIRST_COMPLETED)
            for future in finished:
                (case_id, arm, label), _ = in_flight.pop(future)
                try:
                    row = future.result()
                except Exception as exc:  # noqa: BLE001 - reported; a rerun makes the call again
                    failed.append(
                        {"case_id": case_id, "arm": arm, "config": label,
                         "error": f"{type(exc).__name__}: {exc}"}
                    )  # fmt: skip
                    in_a_row += 1
                    if in_a_row >= MAX_FAILURES_IN_A_ROW:
                        stopped = f"{in_a_row} calls failed in a row"
                    continue
                in_a_row = 0
                row["arm"] = arm
                spent += Decimal(row["cost_usd"])
                rows.append(row)
                log.write(json.dumps(row, sort_keys=True) + "\n")
                log.flush()
                print(
                    f"{len(rows)}/{len(plan)} case {case_id} {arm} {label} {row['validator']} "
                    f"spent ${spent}",
                    flush=True,
                )
    return Outcome(rows, failed, stopped)


def system_prompts() -> dict[str, str]:
    from services.agent import prompt

    root = Path(__file__).resolve().parents[1]
    before = subprocess.run(
        ["git", "-C", str(root), "show", f"{BEFORE_SHA}:{PROMPT_PATH}"],
        check=True, capture_output=True, text=True,
    ).stdout  # fmt: skip
    return {"before": before, "after": prompt.system_text()}


def blob_sha(text: str) -> str:
    return subprocess.run(
        ["git", "hash-object", "--stdin"], input=text, check=True, capture_output=True, text=True
    ).stdout.strip()


def price(
    prices: client.Prices,
    models: Mapping[str, str],
    contexts: Mapping[tuple[int, str], client.CaseContext],
    plan: Sequence[tuple[int, str, str]],
    smoke_doc: Mapping[str, Any],
) -> dict[str, Any]:
    """A projection from the smoke's measured tokens: characters per token for the input, output
    tokens per config. Expected: mean output, warm cache. High: the largest output seen for the
    config, and every call writes the cache."""
    from eval import m06_eval_projection as proj

    ratios = [c["user_chars"] / c["input_tokens"] for c in smoke_doc["calls"]]
    ratio = {"expected": statistics.mean(ratios), "high": min(ratios)}
    measured = {c.label: proj.measured(smoke_doc["calls"], c.label) for c in CONFIGS}
    by_label = {c.label: c for c in CONFIGS}
    smoke_system_chars = smoke_doc["system_chars"]
    out: dict[str, Any] = {"calls": len(plan)}
    for name in ("expected", "high"):
        per: dict[str, Decimal] = {}
        for case_id, arm, label in plan:
            ctx, m = contexts[(case_id, arm)], measured[label]
            prefix = math.ceil(m.prefix * len(ctx.system) / smoke_system_chars)
            cost = proj.call_cost(
                prices,
                models[by_label[label].model_key],
                math.ceil(len(ctx.user) / ratio[name]),
                m.mean_output if name == "expected" else m.max_output,
                prefix,
                cache="read" if name == "expected" else "write",
                batch=False,
            )
            per[f"{arm}/{label}"] = per.get(f"{arm}/{label}", Decimal(0)) + cost
        out[name] = {
            "by_arm_and_config_usd": {k: str(v) for k, v in per.items()},
            "total_usd": str(sum(per.values(), Decimal(0))),
        }
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--price", action="store_true", help="free: write the projected cost and stop")
    p.add_argument("--spend", action="store_true", help="allow the PAID calls")
    p.add_argument("--max-usd", type=Decimal, default=Decimal("5"))
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    if not (args.price or args.spend):
        print("paid calls on validation cases: --price to see the cost, --spend to make them")
        return 2
    transport = None
    if args.spend:
        try:
            transport = client.transport_from_env()
        except client.MissingApiKey as exc:
            print(f"{exc}: nothing was called")
            return 3

    from batch.spark import common
    from eval import m06_common
    from eval.m06_case_truth import to_schema_name
    from services.agent import drafts, evidence, prompt
    from services.common import db

    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    results = common.ROOT / "results" / "M06" / args.ds
    truth = json.loads((results / m06_common.result_name("case_truth", "val")).read_text())
    coverage = json.loads((results / "coverage_val.json").read_text())
    smoke_doc = json.loads((results / "smoke_val.json").read_text())
    cover = {c["case_id"]: c for c in coverage["cases"]}
    well, fps = select_cases(
        truth["cases"],
        {i: c["band"] for i, c in cover.items()},
        exclude=set(smoke_doc["case_ids"]),
    )
    ids = interleave(well, fps)
    by_id = {c["case_id"]: c for c in truth["cases"]}
    systems = system_prompts()
    shas = {arm: blob_sha(text) for arm, text in systems.items()}
    if shas["before"] == shas["after"]:
        raise SystemExit("the two prompts are the same file: nothing to compare")
    cfg = client.AgentConfig.default()

    contexts: dict[tuple[int, str], client.CaseContext] = {}
    case_meta: dict[int, dict[str, Any]] = {}
    pool = db.service_pool(dbname=m06_common.case_db_name(args.ds, "val"))
    try:
        with pool.connection() as conn:
            source = evidence.ArrowTxSource(
                evidence.IcebergDayLoader(evidence.open_lake_table(args.ds))
            )
            for case_id in ids:
                ev, _ = evidence.build_evidence(evidence.load_case_input(conn, case_id), source)
                alerts, total = drafts.load_alert_summaries(conn, case_id)
                user = prompt.render_user(ev, alerts, total, cfg.prompt_version)
                for arm in ARMS:
                    contexts[(case_id, arm)] = client.CaseContext(systems[arm], user, ev)
                t = by_id[case_id]
                case_meta[case_id] = {
                    "kind": t["kind"],
                    "truth_label": to_schema_name(t["label"]),
                    "coverage": cover[case_id]["coverage"] if case_id in cover else None,
                    "total_edges": ev.total_edges,
                    "truncated": ev.truncated,
                    "user_chars": len(user),
                }
    finally:
        pool.close()
    plan = build_plan(ids, ARMS, CONFIGS)
    prices = client.load_prices()
    header = {
        **prov,
        "dataset": args.ds,
        "split": "val",
        "seed": SEED,
        "well_covered_case_ids": sorted(well),
        "false_positive_case_ids": fps,
        "excluded_smoke_case_ids": smoke_doc["case_ids"],
        "prompt_blob_sha": shas,
        "before_commit": BEFORE_SHA,
        "system_chars": {arm: len(text) for arm, text in systems.items()},
        "max_tokens": cfg.max_tokens,
        "cases": {str(i): m for i, m in sorted(case_meta.items())},
    }
    if args.price:
        doc = {
            **header,
            "projection": price(prices, cfg.models, contexts, plan, smoke_doc),
            "note": "A projection from the 5-case smoke's measured tokens; no call was made.",
        }
        common.write_json(results / "tuning_price.json", doc)
        print(json.dumps(doc["projection"], indent=1))
        print(f"wrote {results / 'tuning_price.json'}")
        return 0

    checkpoint = results / "tuning_val_calls.jsonl"
    outcome = run_plan(
        transport, prices, cfg, plan, contexts,
        checkpoint=checkpoint, max_usd=args.max_usd, workers=args.workers,
    )  # fmt: skip
    run = {
        **header,
        "max_usd": str(args.max_usd),
        "planned_calls": len(plan),
        "recorded_calls": len(outcome.rows),
        "failed_calls": outcome.failed,
        "stopped": outcome.stopped,
        "total_cost_usd": str(sum((Decimal(r["cost_usd"]) for r in outcome.rows), Decimal(0))),
    }
    common.write_json(results / "tuning_val_run.json", run)
    print({k: run[k] for k in ("recorded_calls", "stopped", "total_cost_usd")}, outcome.failed)
    return 0 if len(outcome.rows) == len(plan) else 1


if __name__ == "__main__":
    sys.exit(main())
