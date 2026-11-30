"""The minimum closed loop's helpers (M07, D72, D73): which case, the degraded challenger's rows,
and what the report may claim from the gate's verdicts."""

import numpy as np
import pytest

from eval import m07_degraded, m07_loop

pytestmark = pytest.mark.unit


# --- the case: chosen by a fixed rule that reads no outcome ---------------------------------------


def test_the_case_is_the_lowest_passing_id_of_the_earliest_day() -> None:
    cases = [(30, "2022-09-09"), (22, "2022-09-08"), (15, "2022-09-08"), (12, "2022-09-08")]
    tried = []

    def passes(case_id: int) -> bool:
        tried.append(case_id)
        return case_id != 15

    assert m07_loop.choose_case(cases, passes, skip={12}) == (22, "2022-09-08")
    assert tried == [15, 22]  # in order, skipping 12, and never on to a later day


def test_no_passing_draft_on_the_first_day_is_an_error_not_a_later_day() -> None:
    cases = [(15, "2022-09-08"), (30, "2022-09-09")]
    with pytest.raises(RuntimeError, match="2022-09-08"):
        m07_loop.choose_case(cases, lambda c: c == 30, skip=set())


def test_the_synthetic_decision_is_fixed() -> None:
    assert m07_loop.DECISION == ("escalate", "other_suspicious")
    assert m07_loop.REVIEWER == "synthetic-analyst"


# --- the degraded challenger's rows ---------------------------------------------------------------


def test_the_kept_rows_depend_on_the_id_alone_and_repeat() -> None:
    ids = np.arange(100_000)
    mask = m07_degraded.keep(ids, 0.01)
    assert 0.007 < mask.mean() < 0.013
    assert np.array_equal(mask, m07_degraded.keep(ids, 0.01))
    shuffled = ids[::-1]
    assert np.array_equal(m07_degraded.keep(shuffled, 0.01), mask[::-1])


# --- the report takes the loop's verdict as it came, and refuses anything that is not a verdict ---

RULE_2 = {"gate_rule": {"version": "2"}}
PASS = {"dry_run": False, "promote": True, "reasons": [], "config": RULE_2}
REJECT = {"dry_run": False, "promote": False, "reasons": ["r"], "config": RULE_2}
OLD_REJECT = {"dry_run": False, "promote": False, "reasons": ["r"], "config": {}}


def test_a_verdict_without_a_rule_was_given_under_rule_1() -> None:
    assert m07_loop.gate_rule_of(OLD_REJECT) == "1"
    assert m07_loop.gate_rule_of(PASS) == "2"


@pytest.mark.parametrize(
    ("loop", "degraded"),
    [
        ({**PASS, "dry_run": True}, REJECT),
        (PASS, {**REJECT, "dry_run": True}),
        ({**REJECT, "reasons": []}, REJECT),
        (PASS, PASS),
        (REJECT, {**REJECT, "reasons": []}),
        (OLD_REJECT, REJECT),  # the loop's verdict must be under the current rule
        (REJECT, OLD_REJECT),  # and so must the degraded model's
    ],
)
def test_the_report_refuses_what_is_not_a_current_verdict(loop: dict, degraded: dict) -> None:
    with pytest.raises(RuntimeError):
        m07_loop.check_verdicts(loop, degraded)


@pytest.mark.parametrize(("loop", "outcome"), [(PASS, "passed"), (REJECT, "rejected")])
def test_the_loops_own_verdict_is_reported_whichever_it_is(loop: dict, outcome: str) -> None:
    assert m07_loop.check_verdicts(loop, REJECT) == outcome


def test_the_serving_alias_moved_only_if_the_verdict_says_so() -> None:
    held = {"serving_alias_moved": False}
    m07_loop.check_serving(held, "3", "3")
    m07_loop.check_serving({"serving_alias_moved": True}, "3", "8")
    with pytest.raises(RuntimeError, match="serving alias"):
        m07_loop.check_serving(held, "3", "8")
    with pytest.raises(RuntimeError, match="serving alias"):
        m07_loop.check_serving({"serving_alias_moved": True}, "3", "3")


def test_a_held_pass_is_a_state_of_its_own_and_says_what_it_waits_for() -> None:
    verdict = {"held": True, "serving_alias_moved": False, "challenger": {"model_version": "10"}}
    got = m07_loop.serving_state(verdict, guard_written=False, threshold_models=["3"], approvals=0)
    assert got["state"] == "held"
    assert got["held_because"] == "the scorer's swap guard is unwritten"
    assert got["bank_thresholds_name_model"] == ["3"]
    assert got["thresholds_approved_for_challenger"] is False
    assert got["approval_requests_filed"] == 0


@pytest.mark.parametrize(
    ("verdict", "state"),
    [
        ({"held": False, "serving_alias_moved": False}, "unchanged"),
        ({"held": False, "serving_alias_moved": True}, "moved"),
    ],
)
def test_the_other_serving_states(verdict: dict, state: str) -> None:
    doc = {**verdict, "challenger": {"model_version": "10"}}
    got = m07_loop.serving_state(doc, guard_written=True, threshold_models=["3"], approvals=0)
    assert got["state"] == state and "held_because" not in got


def _third(outcome: str, served: bool) -> dict:
    verdict = {"challenger": {"model_version": "10"}}
    return m07_loop.loop_clauses(outcome, verdict, served)[2]


def test_a_held_pass_does_not_meet_new_version_serving_or_a_rejection() -> None:
    assert _third("passed", served=False)["met"] is False
    assert _third("passed", served=True)["met"] is True
    assert _third("rejected", served=False)["met"] is True


def test_the_noise_beside_the_verdict_is_read_from_its_results_file() -> None:
    noise = {
        "summary": {"pr_auc": {"std": 0.01}, "f1": {"std": 0.005}},
        "no_change_control": {"passes_both_metric_checks": False},
    }
    verdict = {"margins": {"pr_auc": -0.003, "f1": 0.001}, "config": {"tolerances": {"x": 1}}}
    got = m07_loop.noise_context(noise, verdict)
    assert got["standard_error_of_a_5_seed_mean"]["pr_auc"] == pytest.approx(0.01 / 5**0.5)
    assert got["loop_margins"] == verdict["margins"]
    assert got["no_change_control"] == {"passes_both_metric_checks": False}


# --- the no-new-rows control through the gate, and what it lets the report say --------------------


def _noise() -> dict:
    return {
        "config": {"train_rows": 100, "train_positives": 10},
        "runs": [{"seed": i, "pr_auc": 0.6 + i / 1000, "f1": 0.65} for i in range(10)],
    }


def _preview(**over: object) -> dict:
    checks = [{"name": "pr_auc", "passed": False}, {"name": "finite_scores", "passed": True}]
    return {
        "dry_run": True,
        "config": RULE_2,
        "challenger": {
            "model_version": "10",
            "build": {"by_source": {"ground_truth": {"rows": 100, "positives": 10}}},
        },
        "seeds": [{"seed": i, "pr_auc": 0.6 + i / 1000, "f1": 0.65} for i in range(5)],
        "checks": checks,
        "promote": False,
        "margins": {"pr_auc": -0.003, "f1": 0.0},
        "reasons": ["r"],
        **over,
    }


def test_the_control_reports_every_check_and_matches_the_noise_runs_seeds() -> None:
    got = m07_loop.no_change_gate(_preview(), _noise())
    assert got["checks_passed"] == {"pr_auc": False, "finite_scores": True}
    assert got["would_pass"] is False and got["same_seed_metrics_as_the_noise_run"] is True
    other = [{"seed": i, "pr_auc": 0.5, "f1": 0.65} for i in range(5)]
    got = m07_loop.no_change_gate(_preview(seeds=other), _noise())
    assert got["same_seed_metrics_as_the_noise_run"] is False


@pytest.mark.parametrize(
    "over",
    [
        {"dry_run": False},  # the control is a preview, never a verdict
        {"config": {}},  # rule 1
        {
            "challenger": {
                "model_version": "10",
                "build": {
                    "by_source": {
                        "ground_truth": {"rows": 100, "positives": 10},
                        "analyst_decision": {"rows": 1, "positives": 1},
                    }
                },
            }
        },
        {
            "challenger": {
                "model_version": "10",
                "build": {"by_source": {"ground_truth": {"rows": 99, "positives": 10}}},
            }
        },
    ],
)
def test_a_control_that_is_not_the_champions_rows_is_refused(over: dict) -> None:
    with pytest.raises(RuntimeError):
        m07_loop.no_change_gate(_preview(**over), _noise())


def test_if_nothing_new_fails_the_gate_a_rejection_is_not_blamed_on_the_new_rows() -> None:
    control = {"would_pass": False, "checks_passed": {"pr_auc": False, "f1": True}}
    got = m07_loop.gate_finding(control, "rejected")
    assert got["gate_passes_a_retrain_with_no_new_rows"] is False
    assert "not evidence that the new rows hurt" in got["reading"] and "pr_auc" in got["reading"]
    got = m07_loop.gate_finding(control, "passed")
    assert "not evidence" in got["reading"]


@pytest.mark.parametrize("outcome", ["passed", "rejected"])
def test_if_nothing_new_passes_the_reading_still_claims_no_improvement(outcome: str) -> None:
    got = m07_loop.gate_finding({"would_pass": True, "checks_passed": {}}, outcome)
    assert got["gate_passes_a_retrain_with_no_new_rows"] is True
    assert "better" not in got["reading"].replace("never that it is better", "")


def test_a_verdict_says_whether_it_was_on_the_degraded_model() -> None:
    assert m07_loop.kind_of({"challenger": {"build": {"degradation": "1%"}}}) == (
        "deliberately_degraded"
    )
    assert m07_loop.kind_of({"challenger": {"build": {}}}) == "loop_challenger"
