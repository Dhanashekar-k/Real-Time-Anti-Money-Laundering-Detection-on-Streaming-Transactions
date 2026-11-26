"""M06: what is really in the evidence of the VALIDATION false positives? EVAL ONLY, no API call.

    uv run python -m eval.m06_fp_neighbourhood --ds hi_small

A false-positive case means no ALERTED transaction is laundering. Its 2-hop neighbourhood may still
hold laundering transactions, even members of a pattern, and then a draft naming a pattern is not
necessarily inventing one. This counts them per case and splits the tuning run's over-calls by
that. Writes results/M06/<ds>/fp_neighbourhood_val.json.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def count_edges(
    tx_ids: Sequence[int], *, laundering: set[int], pattern_of: Mapping[int, str]
) -> dict[str, Any]:
    patterned = [t for t in tx_ids if t in laundering and t in pattern_of]
    return {
        "edges": len(tx_ids),
        "laundering": sum(t in laundering for t in tx_ids),
        "patterned": len(patterned),
        "pattern_types": sorted({pattern_of[t] for t in patterned}),
    }


def split_over_calls(
    rows: Mapping[int, Mapping[str, Any]], called: Mapping[int, bool]
) -> dict[str, dict[str, int]]:
    out = {}
    for name, want in (("no_laundering_edge", False), ("some_laundering_edge", True)):
        ids = [i for i in called if (rows[i]["laundering"] > 0) is want]
        out[name] = {"cases": len(ids), "over_call": sum(called[i] for i in ids)}
    return out


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common
    from eval import m06_common
    from eval.m06_tuning import ARMS, load_checkpoint
    from eval.m06_tuning_report import CONFIG_NAMES, is_over_call
    from services.agent import evidence
    from services.common import db

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    results = common.ROOT / "results" / "M06" / args.ds
    truth = json.loads((results / m06_common.result_name("case_truth", "val")).read_text())
    fp_ids = sorted(c["case_id"] for c in truth["cases"] if c["kind"] == "false_positive")

    wh = common.WAREHOUSE / f"aml_{args.ds}"
    con = common.duckdb_connection()
    raw = f"read_parquet('{wh}/raw_transactions/data/*/[0-9]*.parquet')"
    patterns = f"read_parquet('{wh}/patterns/data/[0-9]*.parquet')"
    laundering = {
        r[0]
        for r in con.execute(f"SELECT tx_id FROM {raw} WHERE is_laundering = 1").fetchall()  # noqa: S608
    }
    pattern_of = dict(con.execute(f"SELECT tx_id, pattern_type FROM {patterns}").fetchall())  # noqa: S608

    name = m06_common.case_db_name(args.ds, "val")
    pool = db.service_pool(dbname=name)
    rows: dict[int, dict[str, Any]] = {}
    try:
        with pool.connection() as conn:
            source = evidence.ArrowTxSource(
                evidence.IcebergDayLoader(evidence.open_lake_table(args.ds))
            )
            for case_id in fp_ids:
                ev, _ = evidence.build_evidence(evidence.load_case_input(conn, case_id), source)
                rows[case_id] = count_edges(
                    [e.tx_id for e in ev.edges], laundering=laundering, pattern_of=pattern_of
                )
    finally:
        pool.close()

    run = json.loads((results / "tuning_val_run.json").read_text())
    calls = load_checkpoint(results / "tuning_val_calls.jsonl")
    sampled = run["false_positive_case_ids"]
    by_setting = {
        f"{arm}/{config}": split_over_calls(
            rows,
            {
                r["case_id"]: is_over_call(r)
                for r in calls
                if r["arm"] == arm and r["config"] == config and r["case_id"] in sampled
            },
        )
        for arm in ARMS
        for config in CONFIG_NAMES
    }

    def totals(ids: Sequence[int]) -> dict[str, int]:
        return {
            "cases": len(ids),
            "with_a_laundering_edge": sum(rows[i]["laundering"] > 0 for i in ids),
            "with_a_patterned_edge": sum(rows[i]["patterned"] > 0 for i in ids),
        }

    doc = {
        **prov,
        "dataset": args.ds,
        "split": "val",
        "all_val_false_positives": totals(fp_ids),
        "tuning_false_positives": totals(sampled),
        "tuning_over_calls_by_setting": by_setting,
        "cases": {str(i): rows[i] for i in fp_ids},
    }
    dst = results / "fp_neighbourhood_val.json"
    common.write_json(dst, doc)
    print(json.dumps({k: doc[k] for k in doc if k != "cases"}, indent=1))
    print(f"wrote {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
