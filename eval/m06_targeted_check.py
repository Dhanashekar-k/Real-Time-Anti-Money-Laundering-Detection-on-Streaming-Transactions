"""M06: the last prompt check, which decides which system prompt is frozen (D65). PAID: --spend.

    uv run --env-file .env python -m eval.m06_targeted_check --ds hi_small --spend --max-usd 0.25

The committed prompt (the "anchored" one) drafts 20 well-covered clean VALIDATION cases (a subset
of the tuning run's 40) and the tuning run's 15 false positives, with Haiku low only, one attempt
each. The owner's rule, pre-registered in D65: freeze it if it names a pattern on at most 8 of the
15 false positives AND gets at least 4 of the 20 well-covered cases right; otherwise freeze the
original prompt. Either way there is no further prompt round.

The calls go through `eval.m06_tuning.run_plan` (hard spend limit, checkpoint, no call paid
twice). When all 35 are recorded it writes results/M06/<ds>/targeted_check_val.json: the decision
and, at no cost, how the original and the tuned prompt did on the same 35 cases in the tuning run.
Nothing here reads the test period; the labels stay in `eval/`.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from eval import m06_tuning as tuning  # noqa: E402
from eval import m06_tuning_report as report  # noqa: E402
from services.agent import client  # noqa: E402

ARM = "anchored"
CONFIG = next(c for c in tuning.CONFIGS if c.label == "haiku_low")
N_WELL, N_FP, SEED = 20, 15, 0
MAX_FALSE_PATTERNS = 8
MIN_CORRECT = 4


def select_check_cases(
    cases: Sequence[Mapping[str, Any]], tuned_well: Sequence[int], tuned_fps: Sequence[int]
) -> tuple[list[int], list[int]]:
    """20 of the tuning run's well-covered cases, by the same seeded round-robin over the types,
    and all of its false positives. No result of any run is read."""
    pool = [c for c in cases if c["case_id"] in set(tuned_well)]
    well, _ = tuning.select_cases(
        pool,
        {i: "well_covered" for i in tuned_well},
        exclude=set(),
        n_well=N_WELL,
        n_fp=0,
        seed=SEED,
    )
    return sorted(well), sorted(tuned_fps)


def decide(scored: Mapping[str, Any]) -> dict[str, Any]:
    """The pre-registered rule. A false positive with no draft counts as a false pattern here:
    it did not answer NONE_EVIDENT, and a failed reply must not help the new prompt pass."""
    well, fp = scored["well_covered"], scored["false_positive"]
    if well["n"] != N_WELL or fp["n"] != N_FP:
        raise ValueError(f"incomplete: {well['n']} of {N_WELL} and {fp['n']} of {N_FP} cases")
    counted = fp["over_call"] + fp["no_draft"]
    checks = {
        "false_patterns_at_most_8": counted <= MAX_FALSE_PATTERNS,
        "well_covered_correct_at_least_4": well["correct"] >= MIN_CORRECT,
    }
    return {
        "false_patterns_counted": counted,
        "well_covered_correct": well["correct"],
        "checks": checks,
        "freeze": ARM if all(checks.values()) else "original",
    }


def block(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    return {
        **report.score(rows),
        "validator": report.validator_block(rows),
        "usage": report.usage_block(rows),
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--spend", action="store_true", help="allow the PAID calls")
    p.add_argument("--max-usd", type=Decimal, default=Decimal("0.25"))
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    if not args.spend:
        print(f"{N_WELL + N_FP} paid calls on validation cases: re-run with --spend")
        return 2
    try:
        transport = client.transport_from_env()
    except client.MissingApiKey as exc:
        print(f"{exc}: nothing was called")
        return 3

    from batch.spark import common
    from eval import m06_common
    from services.agent import drafts, evidence, prompt
    from services.common import db

    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    results = common.ROOT / "results" / "M06" / args.ds
    truth = json.loads((results / m06_common.result_name("case_truth", "val")).read_text())
    tuned = json.loads((results / "tuning_val_run.json").read_text())
    well, fps = select_check_cases(
        truth["cases"], tuned["well_covered_case_ids"], tuned["false_positive_case_ids"]
    )
    ids = tuning.interleave(well, fps)
    systems = tuning.system_prompts()  # before = the original, after = the committed file
    shas = {ARM: tuning.blob_sha(systems["after"]), "original": tuning.blob_sha(systems["before"])}
    shas["tuned"] = tuned["prompt_blob_sha"]["after"]
    if len(set(shas.values())) != 3:
        raise SystemExit(f"the committed prompt is not a new one: {shas}")
    cfg = client.AgentConfig.default()

    contexts: dict[tuple[int, str], client.CaseContext] = {}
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
                if len(user) != tuned["cases"][str(case_id)]["user_chars"]:
                    raise SystemExit(f"case {case_id}: not the evidence the tuning run saw")
                contexts[(case_id, ARM)] = client.CaseContext(systems["after"], user, ev)
    finally:
        pool.close()

    plan = tuning.build_plan(ids, [ARM], [CONFIG])
    checkpoint = results / "targeted_check_calls.jsonl"
    outcome = tuning.run_plan(
        transport, client.load_prices(), cfg, plan, contexts,
        checkpoint=checkpoint, max_usd=args.max_usd, workers=args.workers,
    )  # fmt: skip
    if len(outcome.rows) != len(plan):
        print(f"incomplete, no decision: {len(outcome.rows)}/{len(plan)}", outcome.stopped)
        print(outcome.failed)
        return 1

    def with_meta(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        return [{**r, **tuned["cases"][str(r["case_id"])]} for r in rows]

    new = with_meta(outcome.rows)
    old = with_meta(
        [r for r in tuning.load_checkpoint(results / "tuning_val_calls.jsonl")
         if r["config"] == CONFIG.label and r["case_id"] in set(ids)]
    )  # fmt: skip
    baselines = {
        name: [r for r in old if r["arm"] == arm]
        for name, arm in (("original", "before"), ("tuned", "after"))
    }
    scored = block(new)
    doc = {
        **prov,
        "dataset": args.ds,
        "split": "val",
        "config": CONFIG.label,
        "max_tokens": cfg.max_tokens,
        "max_usd": str(args.max_usd),
        "prompt_blob_sha": shas,
        "well_covered_case_ids": well,
        "false_positive_case_ids": fps,
        "failed_calls": outcome.failed,
        "total_cost_usd": scored["usage"]["cost_usd_total"],
        "rule": {"max_false_patterns": MAX_FALSE_PATTERNS, "min_correct": MIN_CORRECT},
        ARM: scored,
        "same_cases_in_the_tuning_run": {k: block(v) for k, v in baselines.items()},
        "paired_with_anchored": {
            k: report.paired({r["case_id"]: r for r in v}, {r["case_id"]: r for r in new})
            for k, v in baselines.items()
        },
        "decision": decide(scored),
        "limits": "one attempt per case, one run; the 15 false positives are the ones whose "
        "tuning results prompted this edit; the 20 well-covered cases come from the tuning 40",
    }
    dst = results / "targeted_check_val.json"
    common.write_json(dst, doc)
    for name, b in (*doc["same_cases_in_the_tuning_run"].items(), (ARM, scored)):
        print(
            name,
            f"well {b['well_covered']['correct']}/{b['well_covered']['n']}",
            f"fp-over {b['false_positive']['over_call']}/{b['false_positive']['n']}",
            f"no-draft-fp {b['false_positive']['no_draft']}",
            f"validator {b['validator']['first_attempt_pass']['k']}/{b['usage']['calls']}",
        )
    print(doc["decision"], "cost", doc["total_cost_usd"])
    print(f"wrote {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
