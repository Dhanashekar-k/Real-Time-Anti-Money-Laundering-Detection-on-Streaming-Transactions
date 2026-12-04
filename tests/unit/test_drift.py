"""The drift monitor (M08 v2): PSI, binning against the training baseline, day closing, rules."""

import json
import math

import numpy as np
import pytest

from ml import drift_baseline
from services.drift import core, monitor
from services.drift import main as drift_main

pytestmark = pytest.mark.unit


# --- PSI ---------------------------------------------------------------------------------------


def test_psi_of_identical_distributions_is_zero():
    p = [0.1, 0.2, 0.3, 0.4]
    assert core.psi(p, p) == 0.0


def test_psi_known_value():
    e, a = [0.5, 0.5], [0.25, 0.75]
    want = (0.25 - 0.5) * math.log(0.25 / 0.5) + (0.75 - 0.5) * math.log(0.75 / 0.5)
    assert core.psi(e, a) == pytest.approx(want)


def test_psi_is_symmetric_and_non_negative():
    e, a = [0.1, 0.4, 0.5], [0.3, 0.3, 0.4]
    assert core.psi(e, a) == pytest.approx(core.psi(a, e)) and core.psi(e, a) > 0


def test_an_empty_bin_is_floored_at_1e_minus_4_not_infinite():
    got = core.psi([0.5, 0.5, 0.0], [0.5, 0.5, 0.0])
    assert got == 0.0  # both floored to the same value
    got = core.psi([0.5, 0.5, 0.0], [0.4, 0.4, 0.2])
    want = sum((max(a, 1e-4) - max(e, 1e-4)) * math.log(max(a, 1e-4) / max(e, 1e-4))
               for e, a in zip([0.5, 0.5, 0.0], [0.4, 0.4, 0.2], strict=True))  # fmt: skip
    assert got == pytest.approx(want) and math.isfinite(got)


def test_psi_rejects_misaligned_bins():
    with pytest.raises(ValueError):
        core.psi([0.5, 0.5], [1.0])


# --- binning is the baseline's binning ---------------------------------------------------------


def make_baseline_doc(x: np.ndarray, names, scores):
    feats = drift_baseline.feature_distributions(x, names)
    return drift_baseline.assemble(
        feats, scores, {"A": 10.0, "B": 10.0}, {"model_version": "3", "spec_version": 1, "ds": "t"},
        {"from": "a", "to": "b"},
    )  # fmt: skip


@pytest.fixture
def data():
    rng = np.random.default_rng(0)
    x = np.column_stack([rng.normal(size=6000), rng.integers(0, 5, 6000).astype(float)])
    x[::10, 0] = np.nan  # 10 % nulls in the first feature
    scores = rng.beta(1, 20, 6000)
    doc = make_baseline_doc(x, ["f0", "f1"], scores)
    # alerts_per_day keys of the real file are bank_a / bank_b
    doc["alerts_per_day"] = {"bank_a": 10.0, "bank_b": 10.0}
    return x, scores, core.Baseline.from_json(doc, "test")


def test_binning_matches_the_baselines_bin_index(data):
    x, _, base = data
    col = x[:, 1]
    edges = base.features["f1"]["edges"]
    ours = core.feature_bins(edges, col)[:-1]
    theirs = np.bincount(drift_baseline.bin_index(edges, col), minlength=len(edges) + 1)
    assert (ours == theirs).all()


def test_the_training_sample_against_its_own_baseline_has_psi_zero(data):
    x, scores, base = data
    day = core.BankDay()
    day.add_features(base, x)
    day.add_scores(base, scores, ["3"] * len(scores), None)
    rep = core.bank_report(base, "A", day, min_rows=100)
    assert rep["score_psi"] == pytest.approx(0, abs=1e-12)
    assert max(rep["feature_psi"].values()) == pytest.approx(0, abs=1e-12)
    assert core.alert_reasons({**rep, "alerts_rate_ratio": 1.0}) == []


def test_nulls_have_their_own_bin_and_a_null_surge_is_drift(data):
    x, scores, base = data
    shifted = x.copy()
    shifted[:, 0] = np.nan  # the whole feature goes null
    day = core.BankDay()
    day.add_features(base, shifted)
    day.add_scores(base, scores, ["3"] * len(scores), None)
    rep = core.bank_report(base, "A", day, min_rows=100)
    assert rep["feature_psi"]["f0"] > core.ACT and rep["feature_psi"]["f1"] == pytest.approx(
        0, abs=1e-9
    )
    assert rep["top_features"][0]["feature"] == "f0"


def test_a_scaled_feature_and_scores_cross_the_act_threshold(data):
    x, scores, base = data
    x2 = x * np.array([3.0, 1.0])
    day = core.BankDay()
    day.add_features(base, x2)
    day.add_scores(base, np.clip(scores * 3, 0, 1), ["3"] * len(scores), None)
    rep = core.bank_report(base, "A", day, min_rows=100)
    assert rep["feature_psi"]["f0"] > core.ACT and rep["score_psi"] > core.ACT
    assert any("score_psi" in r for r in core.alert_reasons(rep))


# --- the day report and the rules --------------------------------------------------------------


def test_a_thin_day_is_not_judged_at_all(data):
    """Fewer than 10,000 records in either topic: no PSI, and no rule, not even the alert rate."""
    x, scores, base = data
    base.alert_rate_per_1k = {"A": 1.0}
    day = core.BankDay()
    day.add_features(base, x[:50])
    day.add_scores(base, scores[:50], ["3"] * 50, 0.0)  # every score is an alert: 20,000 per 1k
    rep = core.bank_report(base, "A", day)  # the default minimum
    assert rep["judged"] is False and "score_psi" not in rep
    assert rep["alerts"] == 50 and rep["alerts_rate_ratio"] == pytest.approx(1000.0)
    assert core.alert_reasons(rep) == []


def test_the_default_minimum_is_10000_records_in_both_topics(data):
    x, scores, base = data
    assert core.MIN_RECORDS == 10_000
    for n_feat, n_score, want in ((10_000, 10_000, True), (9_999, 10_000, False),
                                  (10_000, 9_999, False)):  # fmt: skip
        d = core.BankDay()
        d.n_features, d.n_scores = n_feat, n_score
        assert core.bank_report(base, "A", d)["judged"] is want


def test_the_alert_rate_is_alerts_per_1k_scored_transactions(data):
    x, scores, base = data
    base.alert_rate_per_1k = {"A": 2.0}
    day = core.BankDay()
    day.add_features(base, x[:5000])
    day.add_scores(base, np.array([0.9] * 10 + [0.0] * 4990), ["3"] * 5000, 0.5)
    rep = core.bank_report(base, "A", day, min_rows=100)
    assert rep["alerts"] == 10 and rep["alerts_per_1k"] == pytest.approx(2.0)
    assert rep["alerts_per_1k_baseline"] == 2.0 and rep["alerts_rate_ratio"] == pytest.approx(1.0)


def judged(**kw):
    return {"judged": True, "score_psi": 0.0, "features_over_act": 0, "alerts_rate_ratio": 1.0,
            "alerts_per_1k": 1.0, "alerts_per_1k_baseline": 1.0, **kw}  # fmt: skip


@pytest.mark.parametrize("ratio", [0.0, 0.49, 1.0, 1.51, 3.0, 100.0])
def test_the_alert_rate_is_not_a_drift_rule(ratio):
    """D86 update 2: it fired on training-window days, so it is a gauge, never an alert."""
    assert core.alert_reasons(judged(alerts_rate_ratio=ratio)) == []
    assert core.alert_reasons(judged(alerts_rate_ratio=None)) == []


@pytest.mark.parametrize(
    "ratio,outside", [(1.0, False), (0.5, False), (1.5, False), (0.49, True), (1.51, True)]
)
def test_the_alert_rate_is_flagged_outside_its_reference_band_only_for_information(
    data, ratio, outside
):
    x, scores, base = data
    base.alert_rate_per_1k = {"A": 1000.0 / ratio}  # the day's rate is then `ratio` x baseline
    day = core.BankDay()
    day.add_features(base, x)
    day.add_scores(base, scores, ["3"] * len(scores), 0.0)  # every score alerts
    rep = core.bank_report(base, "A", day, min_rows=100)
    assert rep["alerts_rate_ratio"] == pytest.approx(ratio)
    assert rep["alerts_rate_outside_band"] is outside
    assert core.alert_reasons(rep) == [] or "alert rate" not in " ".join(core.alert_reasons(rep))


def test_score_psi_rule_is_strictly_above_0_25():
    assert core.alert_reasons(judged(score_psi=0.25)) == []
    assert core.alert_reasons(judged(score_psi=0.2501)) != []


def test_three_features_over_the_act_threshold_fire_two_do_not():
    assert core.alert_reasons(judged(features_over_act=2)) == []
    assert "3 features" in core.alert_reasons(judged(features_over_act=3))[0]


def test_nothing_is_evaluated_for_a_day_that_was_not_judged():
    bad = {"judged": False, "score_psi": 9.0, "features_over_act": 50, "alerts_rate_ratio": 9.0}
    assert core.alert_reasons(bad) == []


def test_excluded_features_are_written_but_not_judged(data):
    x, scores, base = data
    shifted = x.copy()
    shifted[:, 1] = 0.0
    day = core.BankDay()
    day.add_features(base, shifted)
    day.add_scores(base, scores, ["3"] * len(scores), None)
    full = core.bank_report(base, "A", day, min_rows=100, excluded={})
    cut = core.bank_report(base, "A", day, min_rows=100, excluded={"f1": "ramping"})
    assert "f1" in full["feature_psi"] and "f1" not in cut["feature_psi"]
    assert cut["feature_psi_excluded"]["f1"] == pytest.approx(full["feature_psi"]["f1"])
    assert cut["features_over_act"] == full["features_over_act"] - 1


# --- the monitor: event-time days ----------------------------------------------------------------

D0 = 1_662_422_400_000  # 2022-09-06 00:00 UTC
DAY = 86_400_000


def feat_rows(day_offset_ms, n, bank="A", spec=1):
    return [
        {"tx_id": i, "bank_id": bank, "event_ts_ms": D0 + day_offset_ms + i, "spec_version": spec,
         "values": [float(i % 5), 1.0]}
        for i in range(n)
    ]  # fmt: skip


def score_rows(day_offset_ms, n, bank="A", version="3", score=0.05):
    return [
        {"tx_id": i, "bank_id": bank, "event_ts_ms": D0 + day_offset_ms + i, "score": score,
         "model_version": version}
        for i in range(n)
    ]  # fmt: skip


@pytest.fixture
def mon(tmp_path, data):
    _, _, base = data
    return monitor.Monitor(
        base, lambda: {"A": 0.5}, {1: ["f0", "f1"], 2: ["g0", "g1"]}, tmp_path,
        min_rows=10, grace_ms=600_000,
    )  # fmt: skip


def test_a_day_closes_only_when_both_topics_passed_its_end_plus_grace(mon, tmp_path):
    mon.add_features(feat_rows(0, 20))
    mon.add_scores(score_rows(0, 20))
    assert mon.close_ready() == []
    mon.add_features(feat_rows(DAY + 900_000, 5))  # features are past day 1 + grace ...
    assert mon.close_ready() == []  # ... scores are not
    mon.add_scores(score_rows(DAY + 100_000, 5))  # scores are in day 2 but inside the grace
    assert mon.close_ready() == []
    mon.add_scores(score_rows(DAY + 900_000, 5))
    docs = mon.close_ready()
    assert [d["day"] for d in docs] == ["2022-09-06"] and docs[0]["complete"] is True
    written = json.loads((tmp_path / "2022-09-06.json").read_text())
    assert written["banks"]["A"]["rows_scores"] == 20 and written["banks"]["A"]["judged"] is True


def test_a_late_record_for_a_closed_day_is_counted_not_added(mon, tmp_path):
    mon.add_features(feat_rows(0, 20) + feat_rows(DAY + 900_000, 5))
    mon.add_scores(score_rows(0, 20) + score_rows(DAY + 900_000, 5))
    mon.close_ready()
    before = json.loads((tmp_path / "2022-09-06.json").read_text())
    mon.add_features(feat_rows(500, 3))
    assert mon.late_after_close == 3
    assert json.loads((tmp_path / "2022-09-06.json").read_text()) == before  # the file is final


def test_flush_writes_the_open_days_as_incomplete(mon, tmp_path):
    mon.add_features(feat_rows(0, 20))
    mon.add_scores(score_rows(0, 20))
    docs = mon.flush_all()
    assert docs[0]["complete"] is False and (tmp_path / "2022-09-06.json").is_file()


def test_features_of_another_spec_are_not_binned(mon):
    mon.add_features(feat_rows(0, 20, spec=2))
    assert mon.spec_mismatch == 20 and not mon.days


def test_alerts_are_scores_at_or_above_the_banks_threshold(mon):
    rows = score_rows(0, 4, score=0.5) + score_rows(0, 3, score=0.49)
    mon.add_scores(rows)
    assert mon.days["2022-09-06"]["A"].alerts == 4


def test_a_score_of_another_model_version_than_the_baseline_is_flagged(mon):
    mon.add_features(feat_rows(0, 20))
    mon.add_scores(score_rows(0, 20, version="9"))
    assert mon.flush_all()[0]["baseline"]["model_versions_scored_differ"] is True


def test_banks_are_kept_apart(mon):
    mon.add_scores(score_rows(0, 5, bank="A") + score_rows(0, 7, bank="B"))
    assert {b: d.n_scores for b, d in mon.days["2022-09-06"].items()} == {"A": 5, "B": 7}


# --- the real baseline file ----------------------------------------------------------------------


def test_the_real_baseline_loads_and_names_match_the_feature_spec():
    base = drift_main.load_baseline("hi_small")
    names = (core_root() / "features" / f"feature_names_v{1}.txt").read_text().split()
    assert base.names == names and len(names) == 85
    assert base.model_version == "3" and set(base.alerts_per_day) == {"A", "B"}
    for n in names:
        e = base.features[n]
        assert len(e["props"]) == len(e["edges"]) + 1
        assert sum(e["props"]) + e["null_prop"] == pytest.approx(1.0)
    assert sum(base.score_props) == pytest.approx(1.0)


def core_root():
    return drift_main.ROOT


def test_alerts_baseline_follows_the_serving_threshold_mode():
    import yaml

    doc = yaml.safe_load((drift_main.ROOT / "config/thresholds_hi_small.yaml").read_text())
    base = drift_main.load_baseline("hi_small")
    active = {b: doc["banks"][b]["f1_optimal"]["threshold"] for b in ("A", "B")}
    drift_main.alerts_baseline_from_thresholds(base, "hi_small", active)
    assert base.alerts_per_day == {
        b: float(doc["banks"][b]["f1_optimal"]["val_alerts_per_day"]) for b in ("A", "B")
    }
    assert "f1_optimal" in base.alerts_source
    other = drift_main.load_baseline("hi_small")
    drift_main.alerts_baseline_from_thresholds(
        other, "hi_small", {"A": 0.123456}
    )  # matches no mode
    assert other.alerts_per_day == {"A": 200.0, "B": 200.0} and "budget" in other.alerts_source


def test_a_calendar_feature_is_reported_but_not_judged(data):
    x, scores, base = data
    day = core.BankDay()
    day.add_features(base, x)
    day.add_scores(base, scores, ["3"] * len(scores), None)
    base_excl = core.EXCLUDED_FEATURES
    core.EXCLUDED_FEATURES = {"f1": "test"}  # the second feature stands in for day_of_week
    try:
        shifted = x.copy()
        shifted[:, 1] = 0.0  # all rows one value: PSI of f1 is large
        d2 = core.BankDay()
        d2.add_features(base, shifted)
        d2.add_scores(base, scores, ["3"] * len(scores), None)
        rep = core.bank_report(base, "A", d2, min_rows=100)
    finally:
        core.EXCLUDED_FEATURES = base_excl
    assert rep["feature_psi_excluded"]["f1"] > core.ACT
    assert "f1" not in rep["feature_psi"] and rep["features_over_act"] == 0
    assert all(t["feature"] != "f1" for t in rep["top_features"])


def test_day_of_week_is_excluded_and_a_single_day_would_score_far_above_act():
    assert "day_of_week" in core.EXCLUDED_FEATURES
    base = drift_main.load_baseline("hi_small")
    e = core.expected_feature_bins(base.features["day_of_week"])
    one_value = [0.0] * len(e)
    one_value[2] = 1.0  # a whole day on one weekday
    assert core.psi(e, one_value) > 1.0


# --- the watermark is per partition (D86 update 3) -----------------------------------------------


def test_a_partition_running_ahead_does_not_close_a_day_a_slow_one_still_holds(mon, tmp_path):
    """The first version used the largest event time over all partitions: at a fast replay one
    partition is hours ahead of another, and the slow one's records were dropped as late."""
    ahead = feat_rows(DAY + 900_000, 5)
    mon.add_features(feat_rows(0, 20) + ahead, [1] * 20 + [0] * 5)  # partition 0 is past day 1
    mon.add_scores(score_rows(0, 20) + score_rows(DAY + 900_000, 5), [1] * 20 + [0] * 5)
    assert mon.close_ready() == []  # partition 1 has only delivered day 1: its watermark is day 1
    mon.add_scores(score_rows(5_000, 7), [1] * 7)  # more of day 1 from the slow partition
    assert mon.late_after_close == 0
    mon.add_features(feat_rows(DAY + 900_000, 5), [1] * 5)
    mon.add_scores(score_rows(DAY + 900_000, 5), [1] * 5)
    docs = mon.close_ready()
    assert [d["day"] for d in docs] == ["2022-09-06"]
    assert json.loads((tmp_path / "2022-09-06.json").read_text())["banks"]["A"]["rows_scores"] == 27
    assert mon.late_after_close == 0


def test_no_watermark_until_every_partition_of_a_topic_has_delivered(tmp_path, data):
    _, _, base = data
    m = monitor.Monitor(
        base, lambda: {}, {1: ["f0", "f1"]}, tmp_path, min_rows=10,
        partitions={"features": 3, "scores": 1},
    )  # fmt: skip
    m.add_features(feat_rows(DAY + 900_000, 5), [0] * 5)
    m.add_scores(score_rows(DAY + 900_000, 5), [0] * 5)
    assert m.watermark("features") is None and m.close_ready() == []
    m.add_features(feat_rows(0, 20), [1] * 20)
    assert m.watermark("features") is None  # partition 2 has delivered nothing yet
    m.add_features(feat_rows(0, 3), [2] * 3)
    assert m.watermark("features") == D0 + 2  # the slowest partition's largest event time


def test_the_lateness_behind_a_partitions_own_watermark_is_recorded(mon, tmp_path):
    mon.add_features(feat_rows(1_000_000, 2) + feat_rows(1_000_000 - 120_000, 1), [0, 0, 0])
    mon.add_scores(score_rows(0, 2), [0, 0])
    docs = mon.flush_all()
    assert docs[0]["max_lateness_ms_so_far"]["features"] == 120_001  # 1_000_001 - (-120_000 + 0)
    assert docs[0]["max_lateness_ms_so_far"]["scores"] == 0


def test_end_of_input_completes_every_day_but_the_last(mon, tmp_path):
    mon.add_features(feat_rows(0, 20) + feat_rows(DAY, 20) + feat_rows(2 * DAY + 5, 4), [0] * 44)
    mon.add_scores(score_rows(0, 20) + score_rows(DAY, 20) + score_rows(2 * DAY + 5, 4), [0] * 44)
    docs = {d["day"]: d["complete"] for d in mon.end_of_input()}
    assert docs == {"2022-09-06": True, "2022-09-07": True, "2022-09-08": False}
