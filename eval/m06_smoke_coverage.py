"""M06: how much of each case's TRUE laundering pattern does the evidence show? EVAL ONLY.

    uv run python -m eval.m06_smoke_coverage --ds hi_small

For every CLEAN pattern case of the VALIDATION period: take the pattern instance(s) (the pattern
file's `attempt_id`) of the case's alerted transactions, and give every transaction of those
instances exactly one reason: shown in the evidence; in the neighbourhood but cut by the edge cap;
older than the 72 h window; after the cut-off (the alerted transaction); or in time but not in the
2-hop neighbourhood. This bounds what any model or prompt can read from the evidence, so it comes
before judging a model's pattern label. It reads labels and patterns, so it lives in `eval/`; no
API is called. Writes results/M06/<ds>/coverage_val.json.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import statistics
import sys
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

REASONS = ("in_evidence", "cut_by_cap", "before_window", "beyond_two_hops", "after_cutoff")
# PRE-REGISTERED in D65, before any tuned or eval draft existed: do not move them afterwards.
WELL_COVERED_MIN = 0.5  # share >= this: well covered
PARTIAL_MIN = 0.2  # PARTIAL_MIN <= share < WELL_COVERED_MIN: partial; below: unreadable
BANDS = ("well_covered", "partial", "unreadable")


def case_share(reasons: Mapping[str, int]) -> float:
    """The coverage of one case: the share of its pattern instance(s) that the evidence shows."""
    return reasons.get("in_evidence", 0) / sum(reasons.values())


def band(share: float) -> str:
    if share >= WELL_COVERED_MIN:
        return "well_covered"
    return "partial" if share >= PARTIAL_MIN else "unreadable"


def classify(
    instance: Sequence[tuple[int, int]],
    *,
    as_of_tx_id: int,
    as_of_ts_ms: int,
    window_ms: int,
    found: set[int],
    kept: set[int],
) -> dict[str, int]:
    """`instance`: (tx_id, event_ts_ms) of the pattern; `found`: the uncapped neighbourhood;
    `kept`: the edges shown."""
    out: Counter[str] = Counter()
    for tx_id, ts in instance:
        if tx_id in kept:
            out["in_evidence"] += 1
        elif tx_id in found:
            out["cut_by_cap"] += 1
        elif tx_id > as_of_tx_id:
            out["after_cutoff"] += 1
        elif ts <= as_of_ts_ms - window_ms:
            out["before_window"] += 1
        else:
            out["beyond_two_hops"] += 1
    return dict(out)


def _one_summary(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    total = sum(sum(r["reasons"].values()) for r in rows)
    by_reason = {k: sum(r["reasons"].get(k, 0) for r in rows) for k in REASONS}
    shares = [case_share(r["reasons"]) for r in rows]
    bands = Counter(band(s) for s in shares)
    return {
        "cases": len(rows),
        "instance_tx": total,
        "tx_by_reason": by_reason,
        "share_of_instance_tx_shown": by_reason["in_evidence"] / total,
        "median_case_share_shown": statistics.median(shares),
        "cases_by_band": {b: bands[b] for b in BANDS},
        "cases_whole_instance_shown": sum(s == 1 for s in shares),
        "cases_only_alerted_tx_shown": sum(
            r["reasons"].get("in_evidence", 0) <= r["alerted_in_instance"] for r in rows
        ),
    }


def summarise(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    labels = sorted({r["label"] for r in rows})
    out = {name: _one_summary([r for r in rows if r["label"] == name]) for name in labels}
    out["ALL"] = _one_summary(rows)
    return out


@contextlib.contextmanager
def _uncapped(evidence: Any) -> Iterator[None]:
    old = evidence.MAX_EDGES
    evidence.MAX_EDGES = sys.maxsize
    try:
        yield
    finally:
        evidence.MAX_EDGES = old


def pattern_instances(ds: str) -> tuple[dict[int, list[tuple[int, int]]], dict[int, list]]:
    """attempt_id -> its (tx_id, event_ts_ms), and tx_id -> its (attempt_id, pattern type)."""
    from batch.spark import common

    wh = common.WAREHOUSE / f"aml_{ds}"
    con = common.duckdb_connection()
    patterns = f"read_parquet('{wh}/patterns/data/[0-9]*.parquet')"
    raw = f"read_parquet('{wh}/raw_transactions/data/*/[0-9]*.parquet')"
    members = con.execute(
        f"SELECT p.attempt_id, p.pattern_type, p.tx_id, r.event_ts_ms "  # noqa: S608 - fixed paths
        f"FROM {patterns} p JOIN {raw} r USING (tx_id)"
    ).fetchall()
    instances: dict[int, list[tuple[int, int]]] = {}
    of_tx: dict[int, list[tuple[int, str]]] = {}
    for attempt, ptype, tx_id, ts in members:
        instances.setdefault(attempt, []).append((tx_id, ts))
        of_tx.setdefault(tx_id, []).append((attempt, ptype))
    return instances, of_tx


def coverage_rows(
    conn: Any,
    source: Any,
    labels: Mapping[int, str],
    instances: Mapping[int, Sequence[tuple[int, int]]],
    of_tx: Mapping[int, Sequence[tuple[int, str]]],
) -> list[dict[str, Any]]:
    """One row per clean case of `labels` (case_id -> IBM pattern name): coverage and band."""
    from services.agent import evidence

    rows: list[dict[str, Any]] = []
    for case_id, label in sorted(labels.items()):
        case = evidence.load_case_input(conn, case_id)
        shown, _ = evidence.build_evidence(case, source)
        with _uncapped(evidence):
            full, _ = evidence.build_evidence(case, source)
        alerted = {a.tx_id for a in case.alerts}
        attempts = {a for t in alerted for a, ptype in of_tx.get(t, []) if ptype == label}
        union = dict(m for a in attempts for m in instances[a])
        if not union:
            raise SystemExit(f"case {case_id}: no pattern instance for its label {label}")
        reasons = classify(
            sorted(union.items()),
            as_of_tx_id=shown.as_of_tx_id,
            as_of_ts_ms=shown.as_of_ts_ms,
            window_ms=evidence.WINDOW_MS,
            found={e.tx_id for e in full.edges},
            kept={e.tx_id for e in shown.edges},
        )
        rows.append(
            {
                "case_id": case_id,
                "label": label,
                "instances": sorted(attempts),
                "alerted_in_instance": len(alerted & set(union)),
                "reasons": reasons,
                "coverage": case_share(reasons),
                "band": band(case_share(reasons)),
            }
        )
    return rows


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common
    from eval import m06_common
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
    clean = {c["case_id"]: c["label"] for c in truth["cases"] if c["kind"] == "clean"}

    instances, of_tx = pattern_instances(args.ds)
    name = m06_common.case_db_name(args.ds, "val")
    pool = db.service_pool(dbname=name)
    try:
        with pool.connection() as conn:
            source = evidence.ArrowTxSource(
                evidence.IcebergDayLoader(evidence.open_lake_table(args.ds))
            )
            rows = coverage_rows(conn, source, clean, instances, of_tx)
    finally:
        pool.close()

    smoke_path = results / "smoke_val.json"
    smoke_ids = json.loads(smoke_path.read_text())["case_ids"] if smoke_path.exists() else []
    doc = {
        **prov,
        "dataset": args.ds,
        "split": "val",
        "database": name,
        "max_edges": evidence.MAX_EDGES,
        "window_ms": evidence.WINDOW_MS,
        "unit": "transactions of the pattern instance(s) of each clean case's alerted transactions",
        "bands_pre_registered_d65": {
            "well_covered": f"coverage >= {WELL_COVERED_MIN}",
            "partial": f"{PARTIAL_MIN} <= coverage < {WELL_COVERED_MIN}",
            "unreadable": f"coverage < {PARTIAL_MIN}",
        },
        "summary": summarise(rows),
        "smoke_cases": [r for r in rows if r["case_id"] in smoke_ids],
        "cases": rows,
    }
    dst = results / "coverage_val.json"
    common.write_json(dst, doc)
    print(json.dumps({"summary": doc["summary"], "smoke_cases": doc["smoke_cases"]}, indent=1))
    print(f"wrote {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
