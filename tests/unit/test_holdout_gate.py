"""eval/holdout_gate.py: the M07 gate in front of test-period labels.

Fixture: the tiny warehouse of tests/ml/test_data.py. Rows 0-4 are train, 5-7 validation (the gate
window), 8-11 test; ids 2, 6, 9 and 10 are laundering.
"""

from pathlib import Path

import pytest

from eval import holdout_gate as gate
from tests.ml.test_data import DAY, START, _tables, _write

pytestmark = pytest.mark.unit

FIRST_TEST_MS = START + 6 * DAY
END_MS = START + 100 * DAY


@pytest.fixture()
def warehouse(tmp_path: Path) -> Path:
    raw, _feats, pat = _tables()
    _write(tmp_path, "raw_transactions", raw, [raw], sub="part0")
    _write(tmp_path, "patterns", pat, [pat])
    return tmp_path


@pytest.fixture(autouse=True)
def _clean_tree(monkeypatch, tmp_path: Path) -> None:
    monkeypatch.setattr(gate, "_is_dirty", lambda: False)
    monkeypatch.setattr(gate, "_git_sha", lambda: "abc1234")
    monkeypatch.setattr(gate, "LOG_ROOT", tmp_path)  # never the repository's own log


def log_lines(root: Path) -> list[str]:
    path = root / "hi_small" / "test_access_log.txt"
    return path.read_text().splitlines() if path.exists() else []


def read(warehouse: Path, lo: int, hi: int, **kw):
    return gate.read_labels("hi_small", lo_ms=lo, hi_ms=hi, warehouse=warehouse, **kw)


def opened(tmp_path: Path, reader: str = "eval.prequential", **kw) -> "gate.Access":
    kw.setdefault("final", True)
    return gate.open_access(reader, "hi_small", "unit test", **kw)


# --- ranges that do not reach the test period -------------------------------------------------


def test_train_and_validation_rows_need_no_access_and_leave_no_log(warehouse: Path) -> None:
    df = read(warehouse, START, FIRST_TEST_MS)
    assert df["tx_id"].tolist() == list(range(8))
    assert df.loc[df["tx_id"].isin([2, 6]), "y"].tolist() == [1, 1]
    assert log_lines(warehouse) == []


def test_the_gate_window_is_marked_from_the_tables_split_column(warehouse: Path) -> None:
    df = read(warehouse, START, FIRST_TEST_MS)
    assert df.loc[df["in_gate_window"], "tx_id"].tolist() == [5, 6, 7]
    assert "split" not in df.columns  # the split itself is not handed out


def test_the_range_is_half_open(warehouse: Path) -> None:
    assert read(warehouse, START + 2 * DAY, START + 3 * DAY)["tx_id"].tolist() == [2, 3]


# --- ranges that reach it ---------------------------------------------------------------------


@pytest.mark.parametrize("hi", [FIRST_TEST_MS + 1, END_MS])
def test_one_test_row_in_the_range_is_enough_to_refuse(warehouse: Path, hi: int) -> None:
    """A date range, with no split filter anywhere: the case the older string scans miss."""
    with pytest.raises(PermissionError, match="test period"):
        read(warehouse, START, hi)


def test_with_access_the_rows_come_back_and_the_read_is_logged_first(
    warehouse: Path, tmp_path: Path
) -> None:
    access = opened(tmp_path)
    assert log_lines(tmp_path) == []  # nothing is logged until test rows are read
    with pytest.warns(UserWarning, match="test"):
        df = read(warehouse, START, END_MS, access=access)
    assert df["tx_id"].tolist() == list(range(12))
    assert df.attrs["test_rows"] == 4
    (line,) = log_lines(tmp_path)
    assert "git=abc1234" in line and "ds=hi_small" in line
    assert "[eval.prequential] unit test" in line
    assert "test_rows=4" in line and f"range_ms=[{START},{END_MS})" in line
    assert access.lines == [line]


def test_every_read_of_test_rows_is_logged(warehouse: Path, tmp_path: Path) -> None:
    access = opened(tmp_path)
    with pytest.warns(UserWarning):
        read(warehouse, START, END_MS, access=access)
        read(warehouse, FIRST_TEST_MS, END_MS, access=access)
    assert len(log_lines(tmp_path)) == 2


def test_pattern_types_come_with_the_same_gate(warehouse: Path, tmp_path: Path) -> None:
    with pytest.raises(PermissionError):
        read(warehouse, START, END_MS, patterns=True)
    with pytest.warns(UserWarning):
        df = read(warehouse, START, END_MS, patterns=True, access=opened(tmp_path))
    assert df.loc[df["tx_id"] == 9, "pattern_type"].item() == "FAN-OUT"
    assert len(df) == 12


def test_access_for_another_dataset_is_refused(warehouse: Path, tmp_path: Path) -> None:
    access = gate.open_access("eval.prequential", "hi_medium", "unit test", final=True)
    with pytest.raises(PermissionError, match="hi_medium"):
        read(warehouse, START, END_MS, access=access)


def test_something_that_is_not_an_access_object_is_refused(warehouse: Path) -> None:
    with pytest.raises(PermissionError):
        read(warehouse, START, END_MS, access=True)


# --- opening the gate -------------------------------------------------------------------------


def test_no_final_flag_no_access(tmp_path: Path) -> None:
    with pytest.raises(gate.FinalRequired):
        opened(tmp_path, final=False)


def test_final_must_be_true_not_merely_truthy(tmp_path: Path) -> None:
    with pytest.raises(gate.FinalRequired):
        opened(tmp_path, final="0")


def test_an_unregistered_reader_is_refused(tmp_path: Path) -> None:
    with pytest.raises(PermissionError, match="not a registered reader"):
        opened(tmp_path, reader="services.api.main")


@pytest.mark.parametrize("reason", ["", "   ", "two\nlines"])
def test_a_reason_is_one_non_empty_line(tmp_path: Path, reason: str) -> None:
    with pytest.raises(ValueError, match="reason"):
        gate.open_access("eval.prequential", "hi_small", reason, final=True)


def test_a_dirty_tree_is_refused_with_no_override(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(gate, "_is_dirty", lambda: True)
    with pytest.raises(gate.DirtyTree):
        opened(tmp_path)


def test_a_tree_that_becomes_dirty_after_opening_cannot_read(
    warehouse: Path, tmp_path: Path, monkeypatch
) -> None:
    access = opened(tmp_path)
    monkeypatch.setattr(gate, "_is_dirty", lambda: True)
    with pytest.raises(gate.DirtyTree):
        read(warehouse, START, END_MS, access=access)
    assert log_lines(tmp_path) == []


def test_an_access_object_cannot_be_constructed_directly() -> None:
    with pytest.raises(PermissionError):
        gate.Access("eval.prequential", "hi_small", "forged", object())


# --- labels that arrive by another route ------------------------------------------------------


def test_a_derived_read_of_test_labels_is_logged_too(tmp_path: Path) -> None:
    """A training-set build holds test-period labels: whoever loads it records that."""
    access = opened(tmp_path, reader="ml.retrain")
    with pytest.warns(UserWarning):
        gate.record_derived_read(access, ds="hi_small", what="build b1", test_rows=7)
    (line,) = log_lines(tmp_path)
    assert "[ml.retrain] unit test" in line and "build b1" in line and "test_rows=7" in line


def test_a_derived_read_without_access_is_refused() -> None:
    with pytest.raises(PermissionError):
        gate.record_derived_read(None, ds="hi_small", what="build b1", test_rows=7)


def test_a_derived_read_of_another_dataset_is_refused(tmp_path: Path) -> None:
    access = opened(tmp_path, reader="ml.retrain")
    with pytest.raises(PermissionError, match="hi_small"):
        gate.record_derived_read(access, ds="hi_medium", what="build b1", test_rows=7)
    assert log_lines(tmp_path) == []


def test_the_log_location_cannot_be_chosen_by_a_caller() -> None:
    """A read of the real lake must not be loggable somewhere else."""
    import inspect

    assert "results_root" not in inspect.signature(gate.open_access).parameters


@pytest.mark.parametrize("bad", ["hi_small/../x", "x' OR '1", "HI SMALL"])
def test_a_dataset_name_cannot_carry_sql_or_a_path(warehouse: Path, bad: str) -> None:
    with pytest.raises(ValueError, match="dataset"):
        gate.read_labels(bad, lo_ms=0, hi_ms=1, warehouse=warehouse)


def test_the_readers_are_exactly_the_named_modules() -> None:
    assert set(gate.READERS) == {
        "batch.spark.build_training_set",
        "ml.retrain",
        "eval.prequential",
        "eval.qa_estimate",
        "eval.build_eval_set",
    }
