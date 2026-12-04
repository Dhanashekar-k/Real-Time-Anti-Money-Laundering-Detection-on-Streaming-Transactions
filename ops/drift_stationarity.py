"""Which features the drift RULES leave out, and why (M08 v2): config/drift_rule_exclusions.yaml.

    uv run python -m ops.drift_stationarity [--days results/M08/drift_before_fix]

A feature whose daily PSI against the training baseline is large for reasons that are not drift
cannot sit in the rules: it fires every day. The PSI of every excluded feature is STILL computed and
written to each day file (`feature_psi_excluded`); only the rules, the `features_over_*` counts, the
top-feature list and the gauges leave it out. Two sources, both listed per feature in the file:

1. CATEGORIES (named by the owner): the account-age features (monotonic in time: the age of an
   account grows with the history), the 72 h cumulative counts, sums and distinct counts, and the
   format shares (a share of a rare format depends on how large the account's history is).
2. A SCREEN for "still ramping during the training window": a feature is left out if its PSI is
   over 0.25 (in either bank) on at least half of the days that lie INSIDE the training window
   (`baseline.window`: the days before its end). The judged test days are not used for the choice.

Amount features are not a category and stay in the rules unless the screen finds them ramping.
The input is the day files of an UNSHIFTED run that covers the training window.
"""

from __future__ import annotations

import argparse
import json
import math
import re
from pathlib import Path
from typing import Any

import yaml

from services.drift import core

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "config" / "drift_rule_exclusions.yaml"
CATEGORIES: dict[str, tuple[str, str]] = {
    "account_age": (
        r"_account_age_minutes$",
        "monotonic in time: an account's age grows with the history it has in the job",
    ),
    "cumulative_72h": (
        r"_(in|out)_(count|sum_usd_cents)_72h$|_distinct_(in|out)_cp_72h$",
        "72 h cumulative counts, sums and distinct counts: ramp with the population and history",
    ),
    "format_share": (
        r"_format_share_",
        "shares of a payment format: depend on how much history the account has",
    ),
}


def classify(name: str) -> str | None:
    for key, (pattern, _) in CATEGORIES.items():
        if re.search(pattern, name):
            return key
    return None


def screen(
    days: list[dict[str, Any]], names: list[str], train_days: list[str]
) -> dict[str, dict[str, Any]]:
    """Per feature: the training-window days on which either bank's PSI was over ACT."""
    need = math.ceil(len(train_days) / 2)
    by_day = {d["day"]: d for d in days}
    out: dict[str, dict[str, Any]] = {}
    for n in names:
        over = []
        for day in train_days:
            banks = by_day[day]["banks"]
            vals = [b["feature_psi"][n] for b in banks.values() if b.get("feature_psi")]
            if vals and max(vals) > core.ACT:
                over.append(day)
        out[n] = {"days_over_act": len(over), "of": len(train_days), "days": over,
                  "ramping": len(over) >= need}  # fmt: skip
    return out


def build(days: list[dict[str, Any]], window: dict[str, str], names: list[str]) -> dict[str, Any]:
    train_days = sorted(
        d["day"] for d in days
        if window["from"] <= d["day"] < window["to"] and d["complete"]
        and all(b.get("feature_psi") for b in d["banks"].values())
    )  # fmt: skip
    if len(train_days) < 2:
        raise SystemExit(
            "the day files do not cover at least 2 complete days of the training window"
        )
    evidence = screen(days, names, train_days)
    excluded: dict[str, str] = {}
    for n in names:
        cat = classify(n)
        if cat:
            excluded[n] = f"category {cat}: {CATEGORIES[cat][1]}"
        elif evidence[n]["ramping"]:
            e = evidence[n]
            excluded[n] = (
                f"screen: PSI > {core.ACT} on {e['days_over_act']} of {e['of']} "
                "training-window days"
            )
    return {"train_days": train_days, "evidence": evidence, "excluded": excluded}


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--days", type=Path, default=ROOT / "results" / "M08" / "drift_before_fix")
    p.add_argument("--ds", default="hi_small")
    args = p.parse_args(argv)
    days = [json.loads(f.read_text()) for f in sorted(args.days.glob("????-??-??.json"))]
    base = json.loads((ROOT / "results" / "M02" / args.ds / "baseline_dist.json").read_text())
    names = [
        n
        for n in (ROOT / "features" / f"feature_names_v{base['spec_version']}.txt")
        .read_text()
        .split()
        if n not in core.EXCLUDED_FEATURES  # day_of_week: built in, never screened
    ]
    built = build(days, base["window"], names)
    doc = {
        "about": "Features left out of the drift RULES (their PSI is still written to the day "
        "files). Written by ops/drift_stationarity.py; see its docstring and D86.",
        "dataset": args.ds,
        "baseline_model_version": str(base["model_version"]),
        "baseline_window": base["window"],
        "screen": {
            "rule": f"PSI > {core.ACT} (either bank) on at least half of the training-window days",
            "training_window_days_used": built["train_days"],
            "source_day_files": str(args.days.relative_to(ROOT)),
        },
        "categories": {k: {"pattern": v[0], "why": v[1]} for k, v in CATEGORIES.items()},
        "excluded": built["excluded"],
        "retained": [n for n in names if n not in built["excluded"]],
        "evidence": built["evidence"],
        "provenance": common.provenance(),
    }
    OUT.write_text(yaml.safe_dump(doc, sort_keys=False, width=100))
    print(json.dumps({"excluded": len(doc["excluded"]), "retained": len(doc["retained"]),
                      "file": str(OUT.relative_to(ROOT))}))  # fmt: skip
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
