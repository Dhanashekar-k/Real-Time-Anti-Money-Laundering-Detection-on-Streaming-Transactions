"""What the drift rules judge (M08 v2): the excluded features, the alert-rate baseline."""

import json

import pytest
import yaml

from ops import drift_alert_baseline, drift_stationarity
from services.drift import core
from services.drift import main as drift_main

pytestmark = pytest.mark.unit

ROOT = drift_main.ROOT


# --- the exclusion file ------------------------------------------------------------------------


def test_the_exclusions_cover_the_owners_categories_and_keep_the_amount_features():
    excluded = drift_main.load_exclusions()
    names = (ROOT / "features/feature_names_v1.txt").read_text().split()
    for n in names:
        if n.endswith("_account_age_minutes") or "_format_share_" in n:
            assert n in excluded, n  # monotonic in time / the format shares
        if n.endswith(("_count_72h", "_sum_usd_cents_72h")) and n[:2] in ("s_", "r_"):
            assert n in excluded, n  # the 72 h cumulative counts and sums
    assert "day_of_week" in excluded  # built in
    for amount in ("log10_amount_paid_usd", "s_amount_vs_out_avg_72h", "hour_of_day"):
        assert amount not in excluded, amount
    assert set(excluded) <= set(names)


def test_every_exclusion_has_a_reason_and_the_file_is_reproducible_evidence():
    doc = yaml.safe_load((ROOT / "config/drift_rule_exclusions.yaml").read_text())
    assert set(doc["excluded"]) | set(doc["retained"]) == set(doc["evidence"])
    assert not set(doc["excluded"]) & set(doc["retained"])
    assert all(r.startswith(("category ", "screen: ")) for r in doc["excluded"].values())
    assert doc["baseline_model_version"] == "3"
    assert doc["screen"]["training_window_days_used"] == [
        "2022-09-02", "2022-09-03", "2022-09-04", "2022-09-05",
    ]  # fmt: skip
    for n, why in doc["excluded"].items():
        if why.startswith("screen"):
            assert doc["evidence"][n]["ramping"] is True


def test_the_screen_uses_only_training_window_days():
    def day(d, a_psi):
        banks = {b: {"feature_psi": {"f": a_psi, "g": 0.01}} for b in ("A", "B")}
        return {"day": d, "complete": True, "banks": banks}

    days = [day("2022-09-02", 0.5), day("2022-09-03", 0.4), day("2022-09-04", 0.01),
            day("2022-09-05", 0.01), day("2022-09-09", 9.0)]  # fmt: skip
    built = drift_stationarity.build(days, {"from": "2022-09-02", "to": "2022-09-06"}, ["f", "g"])
    assert built["train_days"] == ["2022-09-02", "2022-09-03", "2022-09-04", "2022-09-05"]
    assert "f" in built["excluded"] and "g" not in built["excluded"]  # 2 of 4 days: ramping


def test_a_category_beats_a_quiet_screen():
    days = [
        {"day": f"2022-09-0{i}", "complete": True,
         "banks": {"A": {"feature_psi": {"s_account_age_minutes": 0.0}}}}
        for i in (2, 3, 4, 5)
    ]  # fmt: skip
    built = drift_stationarity.build(
        days, {"from": "2022-09-02", "to": "2022-09-06"}, ["s_account_age_minutes"]
    )
    assert built["excluded"]["s_account_age_minutes"].startswith("category account_age")


def test_too_few_training_days_is_refused():
    with pytest.raises(SystemExit):
        drift_stationarity.build([], {"from": "2022-09-02", "to": "2022-09-06"}, ["f"])


# --- the alert-rate baseline -------------------------------------------------------------------


def test_the_rate_is_alerts_on_validation_per_1000_validation_rows():
    doc = {"banks": {"A": {"f1_optimal": {"threshold": 0.25, "alerts": 351}, "x": 1}}}
    got = drift_alert_baseline.rates(doc, {"A": 500_000})
    assert got["A"]["f1_optimal"]["alerts_per_1k"] == pytest.approx(0.702)
    assert set(got["A"]) == {"f1_optimal"}  # `x` is not a mode


def make_rate_file(tmp_path, model="3", rate=0.64):
    path = tmp_path / "rate.json"
    path.write_text(json.dumps({
        "model_version": model,
        "banks": {"A": {"f1_optimal": {"alerts_per_1k": rate}, "budget": {"alerts_per_1k": 1.0}},
                  "B": {"f1_optimal": {"alerts_per_1k": 0.7}}},
    }))  # fmt: skip
    return path


def active_f1():
    doc = yaml.safe_load((ROOT / "config/thresholds_hi_small.yaml").read_text())
    return {b: doc["banks"][b]["f1_optimal"]["threshold"] for b in ("A", "B")}


def test_the_rate_baseline_is_the_serving_modes(tmp_path):
    base = drift_main.load_baseline("hi_small")
    drift_main.alert_rate_from_baseline_file(
        base, "hi_small", active_f1(), make_rate_file(tmp_path)
    )
    assert base.alert_rate_per_1k == {"A": 0.64, "B": 0.7}  # f1_optimal, not budget (1.0)


def test_no_matching_mode_or_file_or_model_leaves_the_rule_off_and_says_so(tmp_path):
    for path, active in (
        (make_rate_file(tmp_path), {"A": 0.123}),  # a threshold of no mode
        (make_rate_file(tmp_path, model="9"), active_f1()),  # another model
    ):
        base = drift_main.load_baseline("hi_small")
        drift_main.alert_rate_from_baseline_file(base, "hi_small", active, path)
        assert base.alert_rate_per_1k == {} and base.alert_rate_source.startswith("none")
    base = drift_main.load_baseline("hi_small")
    drift_main.alert_rate_from_baseline_file(
        base, "hi_small", active_f1(), tmp_path / "missing.json"
    )
    assert base.alert_rate_per_1k == {} and "missing" in base.alert_rate_source


def test_the_default_monitor_threshold_for_judging_is_the_core_constant():
    assert drift_main.build_parser().parse_args([]).min_rows == core.MIN_RECORDS == 10_000
