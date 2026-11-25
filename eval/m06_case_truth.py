"""Ground truth of the M06 eval cases, from the IBM pattern files (D12, D61). EVAL ONLY.

    uv run python -m eval.m06_case_truth --ds hi_small [--split test|val]

This module reads `is_laundering` and the pattern type, so it lives in `eval/` and must never be
imported by `services/`. For each case in the eval database it joins the case's alerted
transactions to the labels and the patterns, assigns the case's kind and label, and writes the
per-type counts that replace the feasibility upper bounds (`results/M06/<ds>/feasibility.json`):
results/M06/<ds>/case_truth.json.

`--split val` labels the cases of the validation database (`aml_m06_<ds>_val`) and writes
`case_truth_val.json`; it is not a test access and is not logged as one.

The kinds (D61): clean (one pattern type among the alerted laundering transactions), mixed (more
than one: scored against the plurality type, in a separate bucket), tied (the top type is shared:
excluded), unpatterned (alerted laundering, none in a pattern: counted, not scored) and
false_positive (no alerted laundering transaction: the truth is "no pattern", `NONE`).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

TAIL_START = date(2022, 9, 11)  # D17 / D36: the sparse generator tail of HI-Small
_IBM_TO_SCHEMA = {
    "BIPARTITE": "BIPARTITE",
    "CYCLE": "CYCLE",
    "FAN-IN": "FAN_IN",
    "FAN-OUT": "FAN_OUT",
    "GATHER-SCATTER": "GATHER_SCATTER",
    "RANDOM": "RANDOM",
    "SCATTER-GATHER": "SCATTER_GATHER",
    "STACK": "STACK",
    "NONE": "NONE_EVIDENT",
}


@dataclass(frozen=True)
class CaseTruth:
    kind: str  # clean | mixed | tied | unpatterned | false_positive
    label: str  # an IBM pattern name, or NONE | TIED | UNPATTERNED
    types: dict[str, int]  # the alerted laundering transactions per pattern type


def case_truth(alerted: Sequence[tuple[bool, str | None]]) -> CaseTruth:
    """`alerted`: per alerted transaction of the case, (is_laundering, pattern type or None)."""
    if not alerted:
        raise ValueError("a case has at least one alerted transaction")
    laundering = [(flag, ptype) for flag, ptype in alerted if flag]
    if not laundering:
        return CaseTruth("false_positive", "NONE", {})
    types = Counter(ptype for _, ptype in laundering if ptype is not None)
    if not types:
        return CaseTruth("unpatterned", "UNPATTERNED", {})
    ranked = types.most_common()
    if len(ranked) > 1 and ranked[0][1] == ranked[1][1]:
        return CaseTruth("tied", "TIED", dict(types))
    kind = "clean" if len(types) == 1 else "mixed"
    return CaseTruth(kind, ranked[0][0], dict(types))


def to_schema_name(ibm_name: str) -> str:
    """IBM spelling (FAN-IN, NONE) -> the agent schema's enum value (FAN_IN, NONE_EVIDENT)."""
    return _IBM_TO_SCHEMA[ibm_name]


def is_tail(case_day: date) -> bool:
    return case_day >= TAIL_START


def _summarise(cases: list[dict]) -> dict:
    """Per-kind and per-label counts, all days and without the tail."""
    out: dict = {}
    for scope, keep in (("all_days", lambda c: True), ("without_tail", lambda c: not c["tail"])):
        sel = [c for c in cases if keep(c)]
        by_kind = Counter(c["kind"] for c in sel)
        clean = Counter(c["label"] for c in sel if c["kind"] == "clean")
        mixed = Counter(c["label"] for c in sel if c["kind"] == "mixed")
        out[scope] = {
            "cases": len(sel),
            "by_kind": dict(sorted(by_kind.items())),
            "clean_by_label": dict(sorted(clean.items())),
            "mixed_by_plurality_label": dict(sorted(mixed.items())),
        }
    return out


def main(argv: list[str] | None = None) -> int:
    import duckdb
    import pyarrow as pa

    from batch.spark import common
    from eval import m06_common
    from services.common import db

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--split", choices=m06_common.SPLITS, default="test")
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    line = None
    if args.split == "test":
        line = m06_common.log_test_access(
            args.ds, "M06 step 9: ground truth of the eval cases (labels of the alerted tx)", prov
        )
    name = m06_common.case_db_name(args.ds, args.split)
    pool = db.service_pool(dbname=name)
    try:
        with pool.connection() as conn:
            rows = conn.execute(
                "SELECT c.case_id, c.bank_id, c.case_day, a.tx_id FROM cases c "
                "JOIN alerts a USING (case_id) ORDER BY c.case_id, a.tx_id"
            ).fetchall()
    finally:
        pool.close()
    wh = common.WAREHOUSE / f"aml_{args.ds}"
    con = common.duckdb_connection()
    con.register(
        "alerted",
        pa.table(
            {"case_id": [r[0] for r in rows], "tx_id": [r[3] for r in rows]},
            schema=pa.schema([("case_id", pa.int64()), ("tx_id", pa.int64())]),
        ),
    )
    labelled = con.execute(
        f"""
        SELECT a.case_id, r.is_laundering, p.pattern_type
        FROM alerted a
        JOIN read_parquet('{wh}/raw_transactions/data/*/[0-9]*.parquet') r USING (tx_id)
        LEFT JOIN read_parquet('{wh}/patterns/data/[0-9]*.parquet') p USING (tx_id)
        """
    ).fetchall()
    assert len(labelled) == len(rows), "every alert joins one raw row and at most one pattern line"
    per_case: dict[int, list[tuple[bool, str | None]]] = {}
    for case_id, flag, ptype in labelled:
        per_case.setdefault(case_id, []).append((bool(flag), ptype))
    meta = {r[0]: (r[1], r[2]) for r in rows}
    cases = []
    for case_id in sorted(per_case):
        t = case_truth(per_case[case_id])
        bank, day = meta[case_id]
        cases.append(
            {
                "case_id": case_id, "bank_id": bank, "case_day": day.isoformat(),
                "tail": is_tail(day), "n_alerts": len(per_case[case_id]),
                "kind": t.kind, "label": t.label, "types": t.types,
            }
        )  # fmt: skip
    feas = json.loads((common.ROOT / "results" / "M06" / args.ds / "feasibility.json").read_text())
    doc = {
        **prov,
        "dataset": args.ds,
        "split": args.split,
        "database": name,
        "test_access_log_line": line,
        "tail_start": TAIL_START.isoformat(),
        "alerted_transactions": len(rows),
        "summary": _summarise(cases),
        "feasibility_upper_bound_all_days": {
            k: v["cases"] for k, v in feas["cases_upper_bound_all_days"].items()
        },
        "feasibility_upper_bound_without_tail": {
            k: v["cases"] for k, v in feas["cases_upper_bound_without_tail"].items()
        },
        "cases": cases,
    }
    dst = (
        common.ROOT / "results" / "M06" / args.ds / m06_common.result_name("case_truth", args.split)
    )
    common.write_json(dst, doc)
    print(json.dumps(doc["summary"], indent=1))
    print(f"wrote {dst}")
    del duckdb
    return 0


if __name__ == "__main__":
    sys.exit(main())
