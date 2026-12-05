"""M12 evaluation: the match check and the HI-Large cross-evaluation, on small synthetic arrays."""

import numpy as np
import pytest

from eval import m12_cross_eval as ce
from eval import m12_match as mm

pytestmark = pytest.mark.unit
DAY = 86_400_000


def test_match_passes_on_equal_models_and_fails_when_pr_auc_differs_in_the_4th_decimal() -> None:
    rng = np.random.default_rng(0)
    y = (rng.random(5000) > 0.9).astype(np.int8)
    s = np.clip(0.5 * y + rng.random(5000) * 0.6, 0, 1).astype(np.float32)
    bank = np.where(rng.random(5000) > 0.5, "A", "B")
    thr = {"A": 0.5, "B": 0.5}
    same = mm.compare(y, bank, s, s.copy(), thr)
    assert (
        same["passed"]
        and same["max_abs_score_diff"] == 0.0
        and same["rows_with_any_difference"] == 0
    )
    other = (s + rng.normal(scale=0.05, size=5000)).astype(np.float32)
    differ = mm.compare(y, bank, s, other, thr)
    assert not differ["passed"] and differ["max_abs_score_diff"] > 0
    assert round(differ["local_champion"]["pr_auc"], 4) != round(differ["sagemaker"]["pr_auc"], 4)


def test_tail_days_come_from_row_counts_only() -> None:
    days = np.concatenate([np.full(1000, d) for d in range(10)] + [np.full(5, 10), np.full(2, 11)])
    ts = (days * DAY + 12 * 3_600_000).astype(np.int64)
    sparse = ce.tail_days(ts)
    assert sparse["trailing"] == ["1970-01-11", "1970-01-12"] and sparse["leading"] == []
    keep = ce.tail_mask(ts, sparse)
    assert int(keep.sum()) == 10_000


def synthetic(n: int = 60_000) -> dict[str, np.ndarray]:
    rng = np.random.default_rng(3)
    ts = np.sort(rng.integers(0, 12 * DAY, n)).astype(np.int64)
    split = np.where(ts < 7 * DAY, 0, np.where(ts < 9.5 * DAY, 1, 2)).astype(np.int8)
    y = (rng.random(n) < 0.02).astype(np.int8)
    score = np.clip(0.45 * y + rng.random(n) * 0.7, 0, 1).astype(np.float32)
    bank = (rng.random(n) > 0.5).astype(np.int8)
    r5 = (rng.random(n) < 0.01) & (y == 1)
    return {"score": score, "r5": r5, "y": y, "split": split, "bank": bank, "ts": ts}


def test_evaluation_t2_is_picked_on_validation_only_and_results_have_every_part() -> None:
    cols = synthetic()
    t1 = {"A": 0.6, "B": 0.6}
    out = ce.evaluate(cols, t1)
    t2 = out["thresholds"]["T2_hi_large_val_recalibrated"]
    # changing TEST labels must not move T2
    cols2 = {k: v.copy() for k, v in cols.items()}
    cols2["y"][cols2["split"] == 2] = 0
    assert ce.evaluate(cols2, t1)["thresholds"]["T2_hi_large_val_recalibrated"] == t2
    # changing VALIDATION labels does
    cols3 = {k: v.copy() for k, v in cols.items()}
    cols3["y"][cols3["split"] == 1] = (cols3["score"][cols3["split"] == 1] > 0.9).astype(np.int8)
    assert ce.evaluate(cols3, t1)["thresholds"]["T2_hi_large_val_recalibrated"] != t2
    for label in ("test_all", "test_without_tail"):
        s = out[label]
        assert set(s["model"]) == {"T1_hi_medium_frozen", "T2_hi_large_val_recalibrated"}
        assert 0 < s["pr_auc"] <= 1 and "rules_baseline_R5" in s and "at_rules_alert_volume" in s
        assert "pr_curve" not in s["at_rules_alert_volume"]
    assert out["all_scored_rows"]["rows"] == len(cols["y"])
    assert "never saw any HI-Large row" in out["all_scored_rows"]["label"]
    assert sum(out["split_rows"].values()) == len(cols["y"])


def test_the_join_refuses_scores_and_labels_that_are_not_the_same_rows(tmp_path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    (tmp_path / "s").mkdir()
    (tmp_path / "l").mkdir()
    ids = np.arange(10)
    pq.write_table(pa.table({"tx_id": ids, "score": np.zeros(10, np.float32),
                             "r5_alert": np.zeros(10, bool)}), tmp_path / "s" / "a.parquet")  # fmt: skip  # noqa: E501
    lab = {"tx_id": ids[:-1], "y": np.zeros(9, np.int8), "split": ["test"] * 9,
           "bank": ["A"] * 9, "event_ts_ms": np.arange(9)}  # fmt: skip
    pq.write_table(pa.table(lab), tmp_path / "l" / "a.parquet")
    with pytest.raises(SystemExit):
        ce.join(tmp_path / "s", tmp_path / "l")
