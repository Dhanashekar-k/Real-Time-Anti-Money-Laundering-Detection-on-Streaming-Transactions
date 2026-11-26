"""The label-delayed training set (M07 §3, D21, D70).

    uv run python -m batch.spark.build_training_set --ds hi_small --as-of 2022-09-08 \
        --label-delay-days 2 --db aml_m07_hi_small [--test-access]

As of replay day D with delay L, labels come from two places and never overlap:

- **ground truth** for transactions of days <= D - L: every transaction, as investigations would
  have established it by then;
- **analyst decisions** for days in (D - L, D]: only the alerts a decision covers (escalate 1,
  dismiss 0). A decision covers the alerts of its case that existed when the review started
  (`view_started_at`, and never later than the decision), so an alert that arrived while the page
  was open or afterwards was not reviewed. Unreviewed rows get no label and are left out: they are
  not negatives. "Known by D" is the case's replay day, not the wall clock of the click.

Two things are removed from BOTH sources: the 24 h burn-in (D04), and the promotion gate's window,
the M1 validation split `[t1, t2)`. Without the second, a challenger would be graded partly on its
own training rows while the champion never trained on them (owner's decision, D70).

Ground truth is read only through `eval.holdout_gate`, so a build whose truth reaches the test
period needs `--test-access` and is logged. The result goes to the Iceberg table
`lake.aml_<ds>.training_examples`, not to Postgres: ground truth never sits in the case store. The
decisions are copied into the build, so recreating the case database does not change a build.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from batch.spark import common
from eval import holdout_gate
from ml import data

READER = "batch.spark.build_training_set"
GROUND_TRUTH = "ground_truth"
ANALYST = "analyst_decision"
LABEL_OF = {"escalate": 1, "dismiss": 0}
COLUMNS = ["tx_id", "event_ts_ms", "y", "label_source"]
TABLE_DDL = (
    "(build_id string, tx_id bigint, event_ts_ms bigint, y int, label_source string, "
    "as_of string, label_delay_days int)"
)


def table_name(ds: str) -> str:
    return f"lake.aml_{ds}.training_examples"


def day_start_ms(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp() * 1000)


@dataclass(frozen=True)
class Windows:
    truth_hi_ms: int  # ground truth: event_ts_ms < this (days <= D - L)
    decision_hi_ms: int  # decisions: truth_hi_ms <= event_ts_ms < this (days <= D)


def windows(as_of: date, delay_days: int) -> Windows:
    if delay_days < 1:
        raise ValueError(f"the label delay is at least 1 day, got {delay_days}")
    return Windows(
        truth_hi_ms=day_start_ms(as_of - timedelta(days=delay_days) + timedelta(days=1)),
        decision_hi_ms=day_start_ms(as_of + timedelta(days=1)),
    )


# --- the two sources ------------------------------------------------------------------------------


def load_ground_truth(
    ds: str,
    *,
    as_of: date,
    delay_days: int,
    burn_in_end_ms: int,
    access: Any = None,
    warehouse: Path | None = None,
) -> tuple[pd.DataFrame, int]:
    """Truth for [end of burn-in, end of day D - L), and how many of its rows are test rows."""
    w = windows(as_of, delay_days)
    frame = holdout_gate.read_labels(
        ds, lo_ms=burn_in_end_ms, hi_ms=w.truth_hi_ms, access=access, warehouse=warehouse
    )
    return (
        frame[["tx_id", "event_ts_ms", "y", "in_gate_window"]],
        int(frame.attrs["test_rows"]),
    )


# an alert is covered when it existed at the start of the review; LEAST ignores a NULL view time
# and stops a view time later than the decision from widening the coverage
_COVERED = """
    SELECT a.tx_id, a.event_ts_ms, d.decision
      FROM decisions d
      JOIN cases c ON c.case_id = d.case_id
      JOIN alerts a ON a.case_id = d.case_id
     WHERE c.case_day <= %s
       AND a.created_at <= LEAST(d.view_started_at, d.decided_at)
     ORDER BY a.tx_id
"""


def load_decisions(conn: Any, *, as_of: date) -> pd.DataFrame:
    """(tx_id, event_ts_ms, decision) of the alerts covered by decisions on cases up to D."""
    rows = conn.execute(_COVERED, (as_of,)).fetchall()
    return pd.DataFrame(rows, columns=["tx_id", "event_ts_ms", "decision"])


# --- the assembly (pure) --------------------------------------------------------------------------


def assemble(
    truth: pd.DataFrame,
    decisions: pd.DataFrame,
    *,
    as_of: date,
    delay_days: int,
    burn_in_end_ms: int,
    gate_lo_ms: int,
    gate_hi_ms: int,
) -> pd.DataFrame:
    """The build's rows in tx_id order: tx_id, event_ts_ms, y, label_source.

    `truth` must hold nothing newer than D - L: that is an error, not something to filter, because
    it would mean a label was read that the delay says is not known yet.
    """
    w = windows(as_of, delay_days)
    if len(truth) and truth["event_ts_ms"].max() >= w.truth_hi_ms:
        raise ValueError(
            f"ground truth newer than the label delay allows (as of {as_of}, L={delay_days})"
        )
    unknown = sorted(set(decisions["decision"]) - set(LABEL_OF))
    if unknown:
        raise ValueError(f"unknown decision(s) {unknown}")

    def in_gate(ts: pd.Series) -> pd.Series:
        return (ts >= gate_lo_ms) & (ts < gate_hi_ms)

    flagged = truth["in_gate_window"].astype(bool)
    if len(truth) and not (flagged == in_gate(truth["event_ts_ms"].astype("int64"))).all():
        raise ValueError(
            "the table's gate window and split.json's [t1, t2) disagree: one of them is stale"
        )

    gt = truth[(~flagged) & (truth["event_ts_ms"] >= burn_in_end_ms)]
    if gt.empty:
        raise ValueError(f"no ground-truth rows as of {as_of} with L={delay_days}")
    gt = gt.assign(label_source=GROUND_TRUTH)[COLUMNS]

    ts = decisions["event_ts_ms"].astype("int64")
    keep = (ts >= w.truth_hi_ms) & (ts < w.decision_hi_ms) & (ts >= burn_in_end_ms) & ~in_gate(ts)
    dec = decisions[keep].assign(
        y=decisions.loc[keep, "decision"].map(LABEL_OF), label_source=ANALYST
    )[COLUMNS]

    out = pd.concat([gt, dec], ignore_index=True) if len(dec) else gt
    out = out.astype({"tx_id": "int64", "event_ts_ms": "int64", "y": "int32"})
    if out["tx_id"].duplicated().any():
        raise ValueError("a transaction is labelled twice in this build")
    if not out["y"].isin((0, 1)).all():
        raise ValueError("a label is neither 0 nor 1")
    return out.sort_values("tx_id", ignore_index=True)


def content_hash(rows: pd.DataFrame) -> str:
    """SHA-256 over (tx_id, y, label_source) in order: two builds with one hash are one set."""
    h = hashlib.sha256()
    h.update(rows["tx_id"].to_numpy(dtype="int64").tobytes())
    h.update(rows["y"].to_numpy(dtype="int8").tobytes())
    h.update(rows["label_source"].str.cat(sep=",").encode())
    return h.hexdigest()


def summarise(rows: pd.DataFrame) -> dict[str, Any]:
    def day(ms: int) -> str:
        return datetime.fromtimestamp(ms / 1000, tz=UTC).date().isoformat()

    return {
        "rows": int(len(rows)),
        "positives": int(rows["y"].sum()),
        "by_source": {
            source: {
                "rows": int(len(g)),
                "positives": int(g["y"].sum()),
                "first_day": day(int(g["event_ts_ms"].min())),
                "last_day": day(int(g["event_ts_ms"].max())),
            }
            for source, g in rows.groupby("label_source")
        },
        "content_sha256": content_hash(rows),
    }


# --- writing --------------------------------------------------------------------------------------


def write_build(
    spark: Any, ds: str, build_id: str, rows: pd.DataFrame, as_of: date, delay_days: int
) -> None:
    """Append one build to the Iceberg table (never overwrite: older builds stay readable).

    The rows go through a Parquet file on the SSD: PySpark 3.5 is not relied on to take a
    pandas 3 frame. This table gets one snapshot per build, so read it through the catalog
    (`ml.retrain`), never by globbing its Parquet files (the D36 limitation).
    """
    frame = rows.assign(build_id=build_id, as_of=as_of.isoformat(), label_delay_days=delay_days)[
        ["build_id", *COLUMNS, "as_of", "label_delay_days"]
    ]
    frame = frame.astype({"label_delay_days": "int32"})
    staging = common.SPILL_DIR / "training_set"
    staging.mkdir(parents=True, exist_ok=True)
    path = staging / f"{build_id}.parquet"
    frame.to_parquet(path, index=False)
    try:
        table = table_name(ds)
        spark.sql(
            f"CREATE TABLE IF NOT EXISTS {table} {TABLE_DDL} USING iceberg "
            "PARTITIONED BY (build_id)"
        )
        spark.read.parquet(f"file://{path}").writeTo(table).append()
        written = spark.table(table).where(f"build_id = '{build_id}'").count()
        if written != len(rows):
            raise RuntimeError(f"wrote {written} rows for {build_id}, expected {len(rows)}")
    finally:
        path.unlink(missing_ok=True)


def access_for(ds: str, as_of: date, delay_days: int, *, test_access: bool) -> Any:
    """The gate is opened only when the flag asks for it; nothing is read or logged yet."""
    if not test_access:
        return None
    return holdout_gate.open_access(
        READER,
        ds,
        f"M07 training set: ground truth older than the label delay, as_of={as_of} "
        f"label_delay_days={delay_days}",
        final=True,
    )


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--as-of", required=True, type=date.fromisoformat, help="replay day D (UTC)")
    p.add_argument("--label-delay-days", type=int, default=2)
    p.add_argument("--db", help="the case database whose decisions count; omit for none")
    p.add_argument(
        "--test-access",
        action="store_true",
        help="allow ground truth from the test period (logged; needs a clean tree)",
    )
    args = p.parse_args(argv)

    split_doc = json.loads((common.ROOT / "results" / "M01" / args.ds / "split.json").read_text())
    burn_in_end = data.burn_in_end_ms(args.ds)
    access = access_for(args.ds, args.as_of, args.label_delay_days, test_access=args.test_access)

    if args.db:
        from services.common import db

        pool = db.service_pool(dbname=args.db, max_size=1)
        try:
            with pool.connection() as conn:
                decisions = load_decisions(conn, as_of=args.as_of)
        finally:
            pool.close()
    else:
        decisions = pd.DataFrame(columns=["tx_id", "event_ts_ms", "decision"])

    truth, test_rows = load_ground_truth(
        args.ds, as_of=args.as_of, delay_days=args.label_delay_days,
        burn_in_end_ms=burn_in_end, access=access,
    )  # fmt: skip
    rows = assemble(
        truth, decisions, as_of=args.as_of, delay_days=args.label_delay_days,
        burn_in_end_ms=burn_in_end,
        gate_lo_ms=int(split_doc["t1_ms"]), gate_hi_ms=int(split_doc["t2_ms"]),
    )  # fmt: skip

    prov = common.provenance()
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    build_id = f"asof{args.as_of:%Y%m%d}_L{args.label_delay_days}_{stamp}_{prov['git_sha'][:7]}"
    spark = common.get_spark("build_training_set")
    write_build(spark, args.ds, build_id, rows, args.as_of, args.label_delay_days)

    doc = {
        **prov,
        "dataset": args.ds,
        "build_id": build_id,
        "table": table_name(args.ds),
        "config": {
            "as_of": args.as_of.isoformat(),
            "label_delay_days": args.label_delay_days,
            "case_db": args.db,
            "burn_in_end_ms": burn_in_end,
            "excluded_gate_window_ms": [int(split_doc["t1_ms"]), int(split_doc["t2_ms"])],
        },
        **summarise(rows),
        "test_period_ground_truth_rows": test_rows,
        "decision_rows_offered": int(len(decisions)),
        "test_access_log_lines": [] if access is None else access.lines,
    }
    out = common.ROOT / "results" / "M07" / args.ds / "builds" / f"{build_id}.json"
    common.write_json(out, doc)
    print(json.dumps({"build_id": build_id, "rows": doc["rows"], "results": str(out)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
