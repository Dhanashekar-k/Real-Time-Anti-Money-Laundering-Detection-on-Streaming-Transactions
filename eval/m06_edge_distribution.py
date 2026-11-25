"""M06: the distribution of `total_edges` (all 2-hop edges in the 72 h window, before the cap).

    uv run python -m eval.m06_edge_distribution --ds hi_small [--split val] [--ceiling 150]

Builds the REAL evidence (the lake loader, no API, no label, no pattern) of every case of the case
database, takes `total_edges` (which the builder counts before it applies the cap), and reports
p50/p90/p95/max, the residual truncation rate at the current cap, and the cap D64 chooses: the p90,
at most the ceiling (a p90 above the ceiling is a genuine hub: the ceiling is kept and the script
says so). Writes results/M06/<ds>/edge_distribution[_val].json.
"""

from __future__ import annotations

import argparse
import math
import sys
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

CEILING = 150


def percentile(values: list[int], q: float) -> int:
    """Nearest-rank percentile: the smallest value with at least q% of the values at or below it."""
    ordered = sorted(values)
    rank = max(1, math.ceil(q / 100 * len(ordered)))
    return ordered[rank - 1]


@dataclass(frozen=True)
class CapChoice:
    cap: int
    p90: int
    hub: bool  # the p90 is above the ceiling: the ceiling is kept and truncation accepted there


def choose_cap(values: list[int], ceiling: int = CEILING) -> CapChoice:
    p90 = percentile(values, 90)
    return CapChoice(cap=min(p90, ceiling), p90=p90, hub=p90 > ceiling)


def truncation_rate(values: list[int], cap: int) -> float:
    return sum(1 for v in values if v > cap) / len(values)


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common
    from eval import m06_common
    from services.agent import evidence
    from services.common import db

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--split", choices=m06_common.SPLITS, default="val")
    p.add_argument("--ceiling", type=int, default=CEILING)
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    if args.split == "test":
        p.error("the test period is not read for the cap choice: use the validation period")

    name = m06_common.case_db_name(args.ds, args.split)
    pool = db.service_pool(dbname=name)
    totals: list[int] = []
    try:
        with pool.connection() as conn:
            ids = [r[0] for r in conn.execute("SELECT case_id FROM cases ORDER BY case_id")]
            source = evidence.ArrowTxSource(
                evidence.IcebergDayLoader(evidence.open_lake_table(args.ds))
            )
            for case_id in ids:
                ev, _ = evidence.build_evidence(evidence.load_case_input(conn, case_id), source)
                totals.append(int(ev.total_edges))
    finally:
        pool.close()

    choice = choose_cap(totals, args.ceiling)
    current = evidence.MAX_EDGES
    doc = {
        **prov,
        "dataset": args.ds,
        "split": args.split,
        "database": name,
        "cases": len(totals),
        "total_edges": {
            "p50": percentile(totals, 50),
            "p90": percentile(totals, 90),
            "p95": percentile(totals, 95),
            "max": max(totals),
        },
        "percentile_method": "nearest rank",
        "current_cap": current,
        "truncation_rate_at_current_cap": truncation_rate(totals, current),
        "ceiling": args.ceiling,
        "chosen_cap": choice.cap,
        "p90_above_ceiling_hub": choice.hub,
        "truncation_rate_at_chosen_cap": truncation_rate(totals, choice.cap),
        "total_edges_per_case": totals,
    }
    dst = (
        common.ROOT
        / "results"
        / "M06"
        / args.ds
        / m06_common.result_name("edge_distribution", args.split)
    )
    common.write_json(dst, doc)
    print({k: v for k, v in doc.items() if k != "total_edges_per_case"})
    print(f"wrote {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
