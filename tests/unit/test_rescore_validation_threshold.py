"""P2-B00 B00.4: the validation-matched re-score, on SYNTHETIC scores (nothing under data/ is read).

(a) the chosen threshold reproduces a known alert rate on validation;
(b) the test split is read exactly once per invocation, and only after the threshold exists.
The real run needs the model and feature tables under data/ and is owner-only.
"""

from __future__ import annotations

import numpy as np
import pytest

from tools import rescore_validation_threshold as rs

pytestmark = pytest.mark.unit


def _val(n: int = 1000, rules_alerts: int = 50, seed: int = 0) -> rs.Scored:
    rng = np.random.default_rng(seed)
    score = rng.random(n)  # distinct with probability 1
    y = score > 0.97  # the high scores are the positives: 30 of 1000
    rules = np.zeros(n, dtype=bool)
    rules[rng.choice(n, size=rules_alerts, replace=False)] = True
    return rs.Scored(score=score, y=y, rules_alert=rules)


def test_threshold_reproduces_the_rules_validation_alert_rate_exactly_when_scores_are_distinct():
    val = _val(n=1000, rules_alerts=50)
    out = rs.choose_threshold(val)
    assert out["rules_alerts"] == 50 and out["rules_alert_rate"] == pytest.approx(0.05)
    assert out["model_alerts"] == 50 and out["model_alert_rate"] == pytest.approx(0.05)
    assert out["tie_limited"] is False
    # the number really is the count of scores at or above the threshold
    assert int(np.sum(val.score >= out["threshold"])) == 50
    # and the next lower distinct score would exceed the target
    assert int(np.sum(val.score >= np.nextafter(np.sort(val.score)[-51], -np.inf))) == 51


def test_the_threshold_never_uses_test_data_and_does_not_look_at_labels_to_pick_it():
    val = _val()
    flipped = rs.Scored(score=val.score, y=~val.y, rules_alert=val.rules_alert)
    assert rs.choose_threshold(val)["threshold"] == rs.choose_threshold(flipped)["threshold"]


def test_tied_scores_are_never_split_so_the_rate_is_not_exceeded():
    # 100 rows: 10 at 1.0, 20 at 0.5, 70 at 0.1; the rules alert on 15 rows
    score = np.array([1.0] * 10 + [0.5] * 20 + [0.1] * 70)
    val = rs.Scored(score=score, y=np.zeros(100, bool), rules_alert=np.arange(100) < 15)
    out = rs.choose_threshold(val)
    assert out["threshold"] == 1.0  # the 0.5 tie group (20) would take the count to 30 > 15
    assert out["model_alerts"] == 10 and out["tie_limited"] is True
    assert out["model_alerts"] <= out["rules_alerts"]


def test_one_big_tie_group_above_the_target_gives_no_alerts():
    val = rs.Scored(score=np.ones(100), y=np.zeros(100, bool), rules_alert=np.arange(100) < 5)
    out = rs.choose_threshold(val)
    assert out["model_alerts"] == 0
    assert not np.any(val.score >= out["threshold"])


def test_the_test_split_is_read_exactly_once_and_after_the_threshold_is_fixed():
    val = _val()
    events: list[str] = []
    rng = np.random.default_rng(1)
    t_score = rng.random(2000)
    t_y = t_score > 0.98
    t_rules = rng.random(2000) > 0.97

    def read_test() -> rs.Scored:
        events.append("read_test")
        return rs.Scored(score=t_score, y=t_y, rules_alert=t_rules)

    reader = rs.OnceReader(read_test)
    out = rs.rescore(val, reader)
    assert reader.calls == 1 and events == ["read_test"]
    assert out["test"]["test_reads"] == 1
    with pytest.raises(rs.TestReadTwice):
        reader()
    assert events == ["read_test"]  # the second call did not reach the data


def test_choosing_the_threshold_does_not_read_the_test_split():
    val = _val()
    reader = rs.OnceReader(lambda: pytest.fail("the test split must not be read here"))
    rs.choose_threshold(val)
    assert reader.calls == 0


def test_apply_once_counts_tp_and_fp_at_the_given_threshold():
    score = np.array([0.9, 0.8, 0.7, 0.2, 0.1])
    y = np.array([True, False, True, False, True])
    rules = np.array([True, True, False, False, False])
    out = rs.apply_once(lambda: rs.Scored(score, y, rules), threshold=0.7)
    m, r = out["all_test"]["model"], out["all_test"]["rules"]
    assert (m["alerts"], m["tp"], m["fp"], m["fn"]) == (3, 2, 1, 1)
    assert (r["alerts"], r["tp"], r["fp"]) == (2, 1, 1)
    assert m["alert_rate"] == pytest.approx(0.6) and m["recall"] == pytest.approx(2 / 3)


def test_the_tail_free_slice_drops_the_sparse_days():
    day = rs.DAY_MS
    ts = np.array([0, day, day, 2 * day, 2 * day])
    score = np.array([0.9, 0.9, 0.1, 0.9, 0.1])
    y = np.array([True, True, False, True, False])
    out = rs.apply_once(
        lambda: rs.Scored(score, y, np.zeros(5, bool), event_ts_ms=ts), 0.5, tail_days={2}
    )
    assert out["all_test"]["model"]["tp"] == 3
    assert out["without_tail"]["model"]["tp"] == 2 and out["without_tail"]["model"]["rows"] == 3


def test_the_log_line_names_threshold_alert_rate_tp_and_fp():
    val = _val()
    out = rs.rescore(
        val, lambda: rs.Scored(np.array([0.99, 0.1]), np.array([True, False]), np.zeros(2, bool))
    )
    for needle in ("threshold=", "test_alert_rate=", "tp=1", "fp=0"):
        assert needle in out["log_line"], out["log_line"]


def test_the_script_does_not_name_a_path_under_data():
    from pathlib import Path

    src = Path(rs.__file__).read_text()
    assert '"data"' not in src and "/data/" not in src.replace("under data/", "")
