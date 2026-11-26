"""The M07 gate in front of test-period labels (M07 step 2, D70).

Until M07 only the final evaluation read the test split. M07 has to: the label-delayed training set,
the prequential F1, the truth behind the QA estimate and the ground truth of the prompt eval set all
need labels of test-period transactions. They get them here and nowhere else:

- `read_labels` is the only M07 query that returns labels. Rows are chosen by time range, and the
  gate does not trust the range: it asks the table whether any row in it is marked `test` (its
  `split` column). If one is, an `Access` is required. A range with none (train, validation) needs
  no access, as before M07.
- `open_access` gives an `Access` only to a module named in `READERS`, only with the explicit flag,
  and only on a clean tree (no override), like `eval.model_eval.open_test_gate`.
- Every read of test rows appends a line to `results/M02/<ds>/test_access_log.txt` BEFORE the labels
  are queried: time, git SHA, dataset, reader, reason, range and row count.
- `record_derived_read` is the same record for labels that arrive by another route (a stored
  training-set build that contains test-period rows).

The gate window is returned as a flag (`in_gate_window`, the table's own `split = 'val'`), so a
caller can drop the promotion gate's rows without recomputing a boundary; the split column itself is
not handed out.

What this cannot stop: code that passes another module's name, or reads the lake without calling
here. `tests/leakage/test_label_readers.py` lists by name every file that mentions the label, the
raw table, the training-set table or this module, so either shows up as a diff to that list.

The M02 test metrics are not recomputed by anything that reads through here.
"""

from __future__ import annotations

import re
import subprocess
import warnings
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pandas as pd

from batch.spark import common

ROOT = Path(__file__).resolve().parents[1]
LOG_ROOT = ROOT / "results" / "M02"  # one log per dataset, shared with the M02 and M06 reads

# module -> why it needs test-period labels. Adding a reader is a reviewed change.
READERS: Mapping[str, str] = MappingProxyType(
    {
        "batch.spark.build_training_set": "ground truth older than the label delay (D21)",
        "ml.retrain": "loads a stored build that holds test-period labels",
        "eval.prequential": "prequential F1 of the models that served each replayed day",
        "eval.qa_estimate": "the true count behind the QA miss-rate estimate",
        "eval.build_eval_set": "ground-truth pattern of cases added to the regression set",
    }
)

_KEY = object()  # only `open_access` holds it
_DATASET = re.compile(r"[a-z]+(_[a-z]+)*")


class FinalRequired(RuntimeError):
    """Test-period labels were asked for without the explicit flag."""


class DirtyTree(RuntimeError):
    """The code differs from the commit the read would be recorded as."""


class Access:
    """Permission for one reader to read one dataset's test-period labels. Made by `open_access`."""

    def __init__(self, reader: str, ds: str, reason: str, key: object) -> None:
        if key is not _KEY:
            raise PermissionError("an access object is made by open_access() only")
        self.reader, self.ds, self.reason = reader, ds, reason
        self.lines: list[str] = []  # what was logged, for the caller's results file


def _is_dirty() -> bool:
    """Code differs from HEAD (script outputs such as results/ do not count)."""
    return common.git_dirty(ROOT)


def _git_sha() -> str:
    out = subprocess.run(
        ["git", "rev-parse", "--short", "HEAD"], cwd=ROOT, capture_output=True, text=True
    )
    return out.stdout.strip() or "unknown"


def _require_clean() -> None:
    if _is_dirty():
        raise DirtyTree(
            "the working tree has uncommitted code changes: commit first, so the read can be "
            "reproduced from its git SHA (there is no override)"
        )


def open_access(reader: str, ds: str, reason: str, *, final: bool) -> Access:
    """Permission to read test-period labels. Nothing is read or logged yet."""
    if reader not in READERS:
        raise PermissionError(f"{reader!r} is not a registered reader of test-period labels")
    if final is not True:
        raise FinalRequired("test-period labels need the explicit test-access flag")
    if not reason.strip() or "\n" in reason:
        raise ValueError("the reason must be one non-empty line")
    _require_clean()
    return Access(reader, ds, reason.strip(), _KEY)


def _log(access: Access, detail: str) -> None:
    _require_clean()
    warnings.warn(
        f"reading test-period labels of {access.ds} ({access.reader})", UserWarning, stacklevel=3
    )
    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    line = (
        f"{stamp} git={_git_sha()} ds={access.ds} "
        f"reason=[{access.reader}] {access.reason}; {detail}"
    )
    folder = LOG_ROOT / access.ds  # fixed: a caller cannot send the record somewhere else
    folder.mkdir(parents=True, exist_ok=True)
    with open(folder / "test_access_log.txt", "a") as fh:
        fh.write(line + "\n")
    access.lines.append(line)


def _require(access: Any, ds: str) -> Access:
    if not isinstance(access, Access):
        raise PermissionError(
            "the request reaches the test period: open it with eval.holdout_gate.open_access()"
        )
    if access.ds != ds:
        raise PermissionError(f"this access was opened for {access.ds}, not {ds}")
    return access


def record_derived_read(access: Any, *, ds: str, what: str, test_rows: int) -> None:
    """Log that test-period labels of `ds` were loaded from somewhere other than the raw table."""
    _log(_require(access, ds), f"derived read: {what}; test_rows={int(test_rows)}")


def read_labels(
    ds: str,
    *,
    lo_ms: int,
    hi_ms: int,
    access: Access | None = None,
    patterns: bool = False,
    warehouse: Path | None = None,
) -> pd.DataFrame:
    """Labels of the transactions with `lo_ms <= event_ts_ms < hi_ms`, in `tx_id` order.

    Columns: tx_id, event_ts_ms, bank, y, in_gate_window, and pattern_type with `patterns=True`.
    `.attrs["test_rows"]` says how many of them are test-period rows.
    If any row in the range is in the test split, `access` is required and the read is logged first.
    """
    if not _DATASET.fullmatch(ds):  # it goes into a path inside SQL
        raise ValueError(f"not a dataset name: {ds!r}")
    lo, hi = int(lo_ms), int(hi_ms)
    if lo >= hi:
        raise ValueError(f"empty range [{lo}, {hi})")
    wh = warehouse or common.WAREHOUSE
    raw = f"read_parquet('{wh}/aml_{ds}/raw_transactions/data/*/[0-9]*.parquet')"
    in_range = f"r.event_ts_ms >= {lo} AND r.event_ts_ms < {hi}"  # both are ints: nothing free-form

    con = common.duckdb_connection()
    try:
        # reads the split column only, no label
        (test_rows,) = con.execute(
            f"SELECT count(*) FROM {raw} r WHERE {in_range} AND r.split = 'test'"
        ).fetchone()
        if test_rows:
            granted = _require(access, ds)
            _log(granted, f"range_ms=[{lo},{hi}); test_rows={test_rows}")
            allowed = in_range
        else:
            allowed = f"{in_range} AND r.split <> 'test'"  # and nothing else can slip in

        join, column = "", ""
        if patterns:
            pat = f"read_parquet('{wh}/aml_{ds}/patterns/data/[0-9]*.parquet')"
            join = (
                f"LEFT JOIN (SELECT tx_id, pattern_type FROM {pat} WHERE tx_id IS NOT NULL) p "
                "ON p.tx_id = r.tx_id"
            )
            column = ", p.pattern_type"
        frame = con.execute(
            f"SELECT r.tx_id, r.event_ts_ms, r.owner_bank_id AS bank, r.is_laundering AS y, "
            f"r.split = 'val' AS in_gate_window{column} "
            f"FROM {raw} r {join} WHERE {allowed} ORDER BY r.tx_id"
        ).fetchdf()
        frame.attrs["test_rows"] = int(test_rows)  # how many of the rows are test-period rows
        return frame
    finally:
        con.close()
