"""batch/spark/build_training_set.py: the label-delayed training set (D21, D70).

Calendar of the hand-made data: day 0 is 2022-09-01. The burn-in is day 0. The promotion gate's
window is [day 5 13:36, day 7 16:12), as on HI-Small. As of day D with delay L, ground truth covers
days <= D - L and analyst decisions cover days in (D - L, D].
"""

from datetime import UTC, date, datetime
from pathlib import Path

import pandas as pd
import pytest

from batch.spark import build_training_set as bts
from eval import holdout_gate
from tests.ml.test_data import _write

pytestmark = pytest.mark.unit

HOUR = 3_600_000
DAY = 24 * HOUR
DAY0 = int(datetime(2022, 9, 1, tzinfo=UTC).timestamp() * 1000)
BURN_IN_END = DAY0 + DAY
GATE_LO = DAY0 + 5 * DAY + 13 * HOUR + 36 * 60_000
GATE_HI = DAY0 + 7 * DAY + 16 * HOUR + 12 * 60_000


def at(day: int, hour: float = 12.0) -> int:
    return DAY0 + day * DAY + int(hour * HOUR)


def sep(n: int) -> date:
    return date(2022, 9, n)


def truth(*rows: tuple[int, int, int, bool]) -> pd.DataFrame:
    """(tx_id, event_ts_ms, y, in_gate_window)."""
    return pd.DataFrame(rows, columns=["tx_id", "event_ts_ms", "y", "in_gate_window"])


def decided(*rows: tuple[int, int, str]) -> pd.DataFrame:
    """(tx_id, event_ts_ms, decision) of alerts covered by a decision."""
    return pd.DataFrame(rows, columns=["tx_id", "event_ts_ms", "decision"])


NO_DECISIONS = decided()


def assemble(gt: pd.DataFrame, dec: pd.DataFrame, as_of: date, delay: int = 2) -> pd.DataFrame:
    return bts.assemble(
        gt, dec, as_of=as_of, delay_days=delay,
        burn_in_end_ms=BURN_IN_END, gate_lo_ms=GATE_LO, gate_hi_ms=GATE_HI,
    )  # fmt: skip


# --- the windows --------------------------------------------------------------------------------


def test_the_two_windows_are_days_up_to_d_minus_l_and_the_l_days_after() -> None:
    w = bts.windows(sep(8), 2)
    assert w.truth_hi_ms == at(6, 0)  # day 6 is 2022-09-07: truth stops before it
    assert w.decision_hi_ms == at(8, 0)  # and decisions stop at the end of 2022-09-08


@pytest.mark.parametrize("delay", [0, -1])
def test_a_delay_below_one_day_is_refused(delay: int) -> None:
    with pytest.raises(ValueError, match="delay"):
        bts.windows(sep(8), delay)


def test_label_delay_no_ground_truth_after_cutoff() -> None:
    """The max day per label_source respects D - L for truth and (D - L, D] for decisions."""
    gt = truth((1, at(2), 0, False), (2, at(5, 1), 1, False))
    dec = decided((10, at(8, 1), "escalate"), (11, at(9, 23), "dismiss"))
    out = assemble(gt, dec, sep(10))
    by_source = out.groupby("label_source")["event_ts_ms"]
    assert by_source.max()["ground_truth"] < at(8, 0)  # day <= 2022-09-08
    assert by_source.min()["analyst_decision"] >= at(8, 0)
    assert by_source.max()["analyst_decision"] < at(10, 0)


@pytest.mark.parametrize("late_ts", [at(8, 0), at(9)])
def test_ground_truth_newer_than_the_cutoff_is_an_error_not_a_filter(late_ts: int) -> None:
    """The caller must not even have read it: silently dropping it would hide that it did."""
    with pytest.raises(ValueError, match="ground truth newer"):
        assemble(truth((1, at(2), 0, False), (2, late_ts, 1, False)), NO_DECISIONS, sep(10))


# --- the gate window and the burn-in --------------------------------------------------------------


def test_training_set_excludes_gate_window() -> None:
    """No row in [t1, t2) or the burn-in, from either source."""
    gt = truth(
        (0, at(0), 1, False),  # burn-in
        (1, at(2), 0, False),
        (2, GATE_LO - 1, 1, False),  # last row before the gate
        (3, GATE_LO, 1, True),
        (4, GATE_HI - 1, 0, True),
        (5, GATE_HI, 1, False),  # the first test row, as of day 9
    )
    dec = decided(
        (20, GATE_HI - 5, "escalate"),  # a reviewed alert inside the gate window: not a label
        (21, at(8, 1), "dismiss"),
    )
    out = assemble(gt, dec, sep(10))
    assert out["tx_id"].tolist() == [1, 2, 5, 21]
    out = assemble(truth((1, at(2), 0, False)), decided((20, GATE_LO + 1, "escalate")), sep(7))
    assert out["tx_id"].tolist() == [1]


@pytest.mark.parametrize(
    "row", [(3, GATE_LO, 1, False), (1, at(2), 0, True)], ids=["unmarked", "wrongly_marked"]
)
def test_the_tables_gate_flag_and_the_split_file_must_agree(row: tuple) -> None:
    with pytest.raises(ValueError, match="gate window"):
        assemble(truth(row), NO_DECISIONS, sep(10))


# --- analyst decisions ----------------------------------------------------------------------------


def test_decision_labels_are_escalate_1_and_dismiss_0() -> None:
    dec = decided((10, at(8, 1), "escalate"), (11, at(8, 2), "dismiss"))
    out = assemble(truth((1, at(2), 1, False)), dec, sep(9))
    got = out.set_index("tx_id")[["y", "label_source"]].to_dict("index")
    assert got[1] == {"y": 1, "label_source": "ground_truth"}
    assert got[10] == {"y": 1, "label_source": "analyst_decision"}
    assert got[11] == {"y": 0, "label_source": "analyst_decision"}


def test_decisions_outside_the_delay_window_are_not_used() -> None:
    """Older than the window: ground truth covers it. Newer than D: not known yet."""
    dec = decided(
        (10, at(7, 20), "escalate"),  # day 2022-09-08 = D - L: truth's day
        (11, at(8, 1), "escalate"),  # 2022-09-09: in
        (12, at(9, 23), "dismiss"),  # 2022-09-10 = D: in
        (13, at(10, 0), "escalate"),  # 2022-09-11 > D: out
    )
    out = assemble(truth((1, at(2), 0, False)), dec, sep(10))
    assert out["tx_id"].tolist() == [1, 11, 12]


def test_an_unknown_decision_is_an_error() -> None:
    with pytest.raises(ValueError, match="decision"):
        assemble(truth((1, at(2), 0, False)), decided((10, at(8, 1), "maybe")), sep(9))


def test_a_transaction_cannot_have_two_labels() -> None:
    dec = decided((10, at(8, 1), "escalate"), (10, at(8, 1), "dismiss"))
    with pytest.raises(ValueError, match="twice"):
        assemble(truth((1, at(2), 0, False)), dec, sep(9))


def test_rows_come_out_in_tx_id_order_with_the_expected_columns() -> None:
    gt = truth((2, at(3), 0, False), (1, at(2), 1, False))
    out = assemble(gt, decided((9, at(8, 1), "dismiss")), sep(9))
    assert list(out.columns) == ["tx_id", "event_ts_ms", "y", "label_source"]
    assert out["tx_id"].tolist() == [1, 2, 9]


def test_no_ground_truth_at_all_is_an_error() -> None:
    with pytest.raises(ValueError, match="no ground-truth"):
        assemble(truth(), decided((10, at(2), "escalate")), sep(3))


def test_the_content_hash_moves_with_any_label() -> None:
    a = assemble(truth((1, at(2), 0, False)), NO_DECISIONS, sep(9))
    b = assemble(truth((1, at(2), 1, False)), NO_DECISIONS, sep(9))
    assert bts.content_hash(a) == bts.content_hash(a.copy())
    assert bts.content_hash(a) != bts.content_hash(b)


def test_the_summary_counts_by_source_and_gives_the_last_day_of_each() -> None:
    out = assemble(
        truth((1, at(2), 0, False), (2, at(3), 1, False)),
        decided((10, at(8, 1), "escalate")),
        sep(9),
    )
    s = bts.summarise(out)
    assert s["rows"] == 3
    assert s["by_source"]["ground_truth"] == {
        "rows": 2, "positives": 1, "first_day": "2022-09-03", "last_day": "2022-09-04",
    }  # fmt: skip
    assert s["by_source"]["analyst_decision"]["last_day"] == "2022-09-09"


# --- through the gate, on a small warehouse -------------------------------------------------------


def _warehouse(tmp_path: Path) -> Path:
    rows = [
        (0, at(0), "train", 1),
        (1, at(2), "train", 1),
        (2, at(4), "train", 0),
        (3, GATE_LO, "val", 1),
        (4, GATE_HI - 1, "val", 0),
        (5, GATE_HI, "test", 1),
        (6, at(8), "test", 0),
        (7, at(9), "test", 1),
    ]
    raw = pd.DataFrame(rows, columns=["tx_id", "event_ts_ms", "split", "is_laundering"])
    raw["owner_bank_id"] = "A"
    _write(tmp_path, "raw_transactions", raw, [raw], sub="part0")
    return tmp_path


def _truth_for(tmp_path: Path, as_of: date, access=None) -> tuple[pd.DataFrame, int]:
    return bts.load_ground_truth(
        "hi_small", as_of=as_of, delay_days=2, burn_in_end_ms=BURN_IN_END,
        access=access, warehouse=_warehouse(tmp_path),
    )  # fmt: skip


def test_before_the_test_period_no_access_is_needed(tmp_path: Path) -> None:
    gt, test_rows = _truth_for(tmp_path, sep(9))  # truth up to 2022-09-07
    assert gt["tx_id"].tolist() == [1, 2, 3] and test_rows == 0
    out = assemble(gt, NO_DECISIONS, sep(9))
    assert out["tx_id"].tolist() == [1, 2]  # the gate row is read, then dropped


def test_once_truth_reaches_the_test_period_the_gate_is_required(
    tmp_path: Path, monkeypatch
) -> None:
    with pytest.raises(PermissionError):
        _truth_for(tmp_path, sep(10))  # truth up to 2022-09-08, whose evening is test data
    monkeypatch.setattr(holdout_gate, "_is_dirty", lambda: False)
    monkeypatch.setattr(holdout_gate, "LOG_ROOT", tmp_path / "log")
    access = holdout_gate.open_access(
        "batch.spark.build_training_set", "hi_small", "unit test", final=True
    )
    with pytest.warns(UserWarning):
        gt, test_rows = _truth_for(tmp_path, sep(10), access=access)
    assert gt["tx_id"].tolist() == [1, 2, 3, 4, 5] and test_rows == 1
    assert len(access.lines) == 1


def test_the_burn_in_is_never_even_read(tmp_path: Path) -> None:
    gt, _ = _truth_for(tmp_path, sep(9))
    assert 0 not in gt["tx_id"].tolist()


def test_without_the_flag_the_command_line_does_not_open_the_gate(monkeypatch) -> None:
    calls = []
    monkeypatch.setattr(holdout_gate, "open_access", lambda *a, **k: calls.append((a, k)))
    assert bts.access_for("hi_small", sep(10), 2, test_access=False) is None
    assert calls == []
    bts.access_for("hi_small", sep(10), 2, test_access=True)
    ((args, kwargs),) = calls
    assert args[0] == "batch.spark.build_training_set" and kwargs["final"] is True
    assert "as_of=2022-09-10" in args[2] and "label_delay_days=2" in args[2]
