"""M06 Risk 2: which eval cases can the hi_small test period supply? Read-only counts, no model.

    uv run python -m eval.m06_feasibility --ds hi_small

Joins the `patterns` table to `raw_transactions` over the TEST period and counts laundering-
anchored cases per pattern type, as an UPPER BOUND: it assumes every laundering transaction is
alerted. Which ones the champion really alerts needs scores (M06 step 9); this does not score.

A case is one (owner_bank_id, sender_key, UTC day), the key the alert service uses
(`cases` UNIQUE (bank_id, subject_key, case_day)). Its ground-truth label is the majority pattern
type over its laundering transactions that sit in a pattern (ties are counted and reported);
a case whose laundering transactions are all outside any pattern is `UNPATTERNED`. This label
logic is for the eval only: it reads `is_laundering` and `pattern_type` and must never be imported
by `services/`.

Because it reads labels of the test split, it appends one line to
results/M02/<ds>/test_access_log.txt before querying. Writes results/M06/<ds>/feasibility.json.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from batch.spark import common  # noqa: E402

ROOT = common.ROOT
# D17 / D36: the last 8 days of HI-Small (2022-09-11 to 2022-09-18) are the sparse generator tail.
TAIL_START = "2022-09-11"


def _log_test_access(ds: str, sha: str, dirty: bool) -> str:
    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    version = f"{sha[:7]}{'+dirty' if dirty else ''}"
    line = (
        f"{stamp} git={version} ds={ds} reason=M06 feasibility: label counts of patterns x "
        "raw_transactions over the test period (no model, no scores)"
    )
    log = ROOT / "results" / "M02" / ds / "test_access_log.txt"
    with log.open("a") as fh:
        fh.write(line + "\n")
    return line


def _case_counts(con, where: str) -> dict:
    """Per-label case counts for the test groups matching `where` (a condition on column day)."""
    rows = con.execute(
        f"""
        WITH laun AS (
            SELECT t.owner_bank_id AS bank, t.sender_key AS subj, t.event_ts_day AS day,
                   p.pattern_type AS ptype, p.attempt_id AS attempt, t.tx_id
            FROM tx t LEFT JOIN pat p USING (tx_id)
            WHERE t.is_laundering = 1 AND {where}
        ),
        per_type AS (
            SELECT bank, subj, day, ptype, count(*) AS n FROM laun WHERE ptype IS NOT NULL
            GROUP BY ALL
        ),
        ranked AS (
            SELECT bank, subj, day, ptype, n,
                   rank() OVER (PARTITION BY bank, subj, day ORDER BY n DESC) AS rk,
                   count(*) OVER (PARTITION BY bank, subj, day) AS n_types
            FROM per_type
        ),
        top AS (  -- cases whose top rank is shared by several types are ties
            SELECT bank, subj, day, count(*) FILTER (WHERE rk = 1) AS n_top,
                   any_value(ptype) FILTER (WHERE rk = 1) AS ptype, max(n_types) AS n_types
            FROM ranked GROUP BY ALL
        ),
        cases AS (SELECT DISTINCT bank, subj, day FROM laun)
        SELECT coalesce(top.ptype, 'UNPATTERNED') AS label,
               count(*) AS cases,
               count(*) FILTER (WHERE top.n_top > 1) AS tied,
               count(*) FILTER (WHERE top.n_types > 1) AS mixed_types
        FROM cases LEFT JOIN top USING (bank, subj, day)
        GROUP BY ALL ORDER BY label
        """
    ).fetchall()
    return {r[0]: {"cases": r[1], "tied_majority": r[2], "mixed_types": r[3]} for r in rows}


def run(ds: str) -> dict:
    prov = common.provenance()
    split = json.loads((ROOT / "results" / "M01" / ds / "split.json").read_text())
    metrics = json.loads((ROOT / "results" / "M02" / ds / "metrics.json").read_text())
    t2 = int(split["t2_ms"])
    log_line = _log_test_access(ds, prov["git_sha"], prov["git_dirty"])

    wh = common.WAREHOUSE / f"aml_{ds}"
    con = common.duckdb_connection()
    # `[0-9]*.parquet` skips the `._*` AppleDouble files exFAT leaves next to the data files
    con.execute(
        "CREATE VIEW tx AS SELECT tx_id, event_ts_ms, event_ts_day, owner_bank_id, sender_key, "
        f"is_laundering FROM read_parquet('{wh}/raw_transactions/data/*/[0-9]*.parquet') "
        f"WHERE event_ts_ms >= {t2}"
    )
    con.execute(
        "CREATE VIEW pat AS SELECT tx_id, attempt_id, pattern_type, ambiguous "
        f"FROM read_parquet('{wh}/patterns/data/[0-9]*.parquet')"
    )
    n_test, n_laun = con.execute("SELECT count(*), sum(is_laundering) FROM tx").fetchone()
    pat_dupes = con.execute(
        "SELECT count(*) FROM (SELECT tx_id FROM pat GROUP BY tx_id HAVING count(*) > 1)"
    ).fetchone()[0]
    laun_by_type = dict(
        con.execute(
            "SELECT coalesce(p.pattern_type, 'UNPATTERNED'), count(*) FROM tx t "
            "LEFT JOIN pat p USING (tx_id) WHERE t.is_laundering = 1 GROUP BY ALL ORDER BY 1"
        ).fetchall()
    )
    attempts_by_type = dict(
        con.execute(
            "SELECT p.pattern_type, count(DISTINCT p.attempt_id) "
            "FROM tx t JOIN pat p USING (tx_id) "
            "WHERE t.is_laundering = 1 GROUP BY ALL ORDER BY 1"
        ).fetchall()
    )
    # a subject account's bank must be the case's bank_id: owner_bank_id is what the pipeline uses
    f1 = metrics["at_f1_optimal_threshold"]
    return {
        **prov,
        "dataset": ds,
        "config": {
            "t2_ms": t2,
            "tail_start": TAIL_START,
            "case_key": "(owner_bank_id, sender_key, UTC day)",
            "label": "majority pattern_type over the case's laundering tx that sit in a pattern",
            "bound": "UPPER BOUND: assumes every laundering transaction is alerted",
        },
        "test_access_log_line": log_line,
        "test_rows": n_test,
        "test_rows_expected": split.get("test_rows", "not in split.json"),
        "test_laundering_rows": int(n_laun),
        "pattern_table_tx_ids_in_more_than_one_line": pat_dupes,
        "test_laundering_rows_by_pattern_type": laun_by_type,
        "test_attempts_touched_by_type": attempts_by_type,
        "cases_upper_bound_all_days": _case_counts(con, "true"),
        "cases_upper_bound_without_tail": _case_counts(
            con, f"t.event_ts_day < DATE '{TAIL_START}'"
        ),
        "champion_alerts_at_f1_optimal": {
            "source": "results/M02/<ds>/metrics.json at_f1_optimal_threshold",
            "all_test": f1["all_test"]["model"],
            "without_tail": f1["without_tail"]["model"],
            "note": "TRANSACTION alerts (tp = alerted laundering rows, fp = alerted non-laundering"
            " rows), not cases; per-type alerted counts need scores (step 9)",
        },
    }


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--ds", required=True)
    args = ap.parse_args(argv)
    common.require_data_root()
    doc = run(args.ds)
    out = ROOT / "results" / "M06" / args.ds / "feasibility.json"
    common.write_json(out, doc)
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
