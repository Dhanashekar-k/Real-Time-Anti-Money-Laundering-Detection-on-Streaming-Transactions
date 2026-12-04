"""ops/drift_experiment.py: the summary of day files and the detection delay (pure parts)."""

import json

import pytest

from ops import drift_experiment as de

pytestmark = pytest.mark.unit


def day(d, score=0.01, fmax=0.02, over=0, complete=True, judged=True, reasons=None, bank="A"):
    r = {
        "judged": judged, "rows_scores": 50_000, "alerts": 40, "alerts_per_1k": 0.8,
        "alerts_per_1k_baseline": 0.64, "alerts_rate_ratio": 1.25, "alert_reasons": reasons or [],
    }  # fmt: skip
    if judged:
        r.update(score_psi=score, feature_psi={"f0": fmax, "f1": 0.0}, features_over_watch=over,
                 features_over_act=over, top_features=[{"feature": "f0", "psi": fmax}],
                 feature_psi_excluded={"s_account_age_minutes": 8.0})  # fmt: skip
    return {"day": d, "complete": complete, "banks": {bank: r},
            "drift_alert": {"fired": bool(reasons), "by_bank": {bank: reasons} if reasons else {}},
            "baseline": {}, "config": {}}  # fmt: skip


def test_the_check_passes_only_when_no_rule_fires_on_a_judged_bank_day():
    days = [
        day(
            "2022-09-07", score=0.9, reasons=["score_psi 0.9 > 0.25"]
        ),  # warm-up: before JUDGE_FROM
        day("2022-09-09", score=0.04, fmax=0.07),
        day("2022-09-10", score=0.06, fmax=0.12),
        day("2022-09-11", score=0.8, complete=False),  # not complete
        day("2022-09-12", judged=False),  # too thin
    ]
    s = de.summarize_false_alarm(days, "2022-09-09")
    assert s["judged_bank_days"] == 2 and s["passed"] is True
    assert s["max_score_psi_judged"]["score_psi"] == 0.06
    assert s["max_retained_feature_psi_judged"]["max_retained_feature_psi"] == 0.12
    assert s["max_excluded_feature_psi_judged"]["max_excluded_feature_psi"] == 8.0
    assert s["drift_alerts_on_judged_bank_days"] == []
    assert s["judged_bank_days_firing_by_rule"] == {
        "score_psi": 0,
        "features_over_act": 0,
    }


def test_any_rule_firing_on_a_judged_bank_day_fails_the_check_and_is_counted_by_rule():
    days = [
        day("2022-09-09", reasons=["score_psi 0.3 > 0.25"]),
        day(
            "2022-09-10",
            reasons=["3 features with PSI > 0.25"],
        ),
    ]  # fmt: skip
    s = de.summarize_false_alarm(days, "2022-09-09")
    assert s["passed"] is False
    assert s["judged_bank_days_firing_by_rule"] == {
        "score_psi": 1,
        "features_over_act": 1,
    }
    assert [x[:2] for x in s["drift_alerts_on_judged_bank_days"]] == [
        ("2022-09-09", "A"),
        ("2022-09-10", "A"),
    ]


def test_an_empty_or_unjudged_run_does_not_pass():
    s = de.summarize_false_alarm([], "2022-09-09")
    assert s["max_score_psi_judged"] is None and s["judged_bank_days"] == 0 and s["passed"] is False
    s = de.summarize_false_alarm([day("2022-09-09", judged=False)], "2022-09-09")
    assert s["passed"] is False


def test_detection_delay_is_the_first_alert_day_minus_the_shift_day():
    days = [
        day("2022-09-08"),
        day("2022-09-09", reasons=["3 features with PSI > 0.25"]),
        day("2022-09-10", reasons=["score_psi 0.4 > 0.25"]),
    ]
    d = de.detection(days, "2022-09-09", "A")
    assert d["first_alert_day"] == "2022-09-09" and d["detection_delay_days"] == 0
    assert d["alert_days"] == ["2022-09-09", "2022-09-10"]
    d = de.detection(days, "2022-09-08", "A")  # an alert on the shift day or later only
    assert d["detection_delay_days"] == 1 and d["first_alert_day"] == "2022-09-09"


def test_no_alert_after_the_shift_means_no_delay_rather_than_zero():
    d = de.detection([day("2022-09-09"), day("2022-09-10")], "2022-09-09", "A")
    assert d["first_alert_day"] is None and d["detection_delay_days"] is None


def test_only_day_files_are_cleared(tmp_path):
    for n in ("2022-09-09.json", "2022-09-10.json", "notes.json", "shift"):
        (tmp_path / n).write_text("{}") if n != "shift" else (tmp_path / n).mkdir()
    assert de.clear_day_files(tmp_path) == 2
    assert sorted(f.name for f in tmp_path.iterdir()) == ["notes.json", "shift"]
    assert de.read_days(tmp_path) == []


def test_read_days_orders_by_date(tmp_path):
    for d in ("2022-09-10", "2022-09-09"):
        (tmp_path / f"{d}.json").write_text(json.dumps({"day": d}))
    assert [x["day"] for x in de.read_days(tmp_path)] == ["2022-09-09", "2022-09-10"]


def test_the_features_over_the_threshold_at_the_first_alert_are_listed_with_their_kind():
    d0 = day("2022-09-09", reasons=["3 features with PSI > 0.25"])
    d0["banks"]["A"]["feature_psi"] = {
        "log10_amount_paid_usd": 0.9, "s_amount_vs_out_avg_72h": 0.4, "r_in_sum_usd_cents_1h": 0.3,
        "s_in_count_1h": 0.28, "f0": 0.05,
    }  # fmt: skip
    d = de.detection([d0], "2022-09-09", "A")
    first = d["at_first_alert"][0]
    assert [f["feature"] for f in first["features_over_act"]] == [
        "log10_amount_paid_usd", "s_amount_vs_out_avg_72h", "r_in_sum_usd_cents_1h", "s_in_count_1h"
    ]  # fmt: skip
    assert first["amount_features_over_act"] == 3
    assert d["per_bank_day"][0]["day"] == "2022-09-09"


def test_the_shift_spec_gives_its_bank():
    assert de.parse_shift_bank("bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=3") == "B"
    assert de.parse_shift_bank("bank=A,from_day=2022-09-09,kind=amount_scale,factor=3") == "A"


def test_the_sweep_entry_reads_rules_crossed_features_and_completeness_from_day_files():
    d0 = day("2022-09-08", bank="B")  # before the shift: not in the entry
    d1 = day("2022-09-09", reasons=["3 features with PSI > 0.25"], bank="B", over=3)
    b = d1["banks"]["B"]
    b.update(rows_features=1000, rows_scores=990, features_over_act=3)
    b["feature_psi"] = {"log10_amount_paid_usd": 0.4, "r_in_sum_usd_cents_1h": 0.3,
                        "s_amount_vs_out_avg_72h": 0.9, "s_in_count_1h": 0.1}  # fmt: skip
    d2 = day("2022-09-10", bank="B", judged=False)
    run_doc = {"shift": "bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=10",
               "result": de.detection([d0, d1, d2], "2022-09-09", "B")}  # fmt: skip
    e = de.sweep_entry(run_doc, [d0, d1, d2])
    assert e["detection_delay_days"] == 0 and e["any_rule_fired"] is True
    assert [r["day"] for r in e["bank_days"]] == ["2022-09-09"]  # d2 was not judged
    r = e["bank_days"][0]
    assert [f["feature"] for f in r["retained_features_over_act"]] == [
        "s_amount_vs_out_avg_72h", "log10_amount_paid_usd", "r_in_sum_usd_cents_1h"
    ]  # fmt: skip
    assert r["rule_3_features_fires"] is True and r["rule_score_psi_fires"] is False
    assert r["scores_over_features"] == pytest.approx(0.99)
    assert set(r["amount_features_psi"]) == {
        "log10_amount_paid_usd", "r_in_sum_usd_cents_1h", "s_amount_vs_out_avg_72h"
    }  # fmt: skip


def test_the_run_files_are_named_by_the_factor():
    assert de.shift_tag("bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=30") == "f30"
    assert de.shift_tag("bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=1.5") == "f1.5"
