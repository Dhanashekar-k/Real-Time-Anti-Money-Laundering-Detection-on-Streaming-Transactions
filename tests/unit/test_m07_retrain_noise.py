"""The retraining-noise measurement (M07, D73): the method is fixed, these hold it to it."""

import statistics

import pytest

from eval import m07_retrain_noise as noise

pytestmark = pytest.mark.unit

CHAMPION = {"pr_auc": 0.60, "f1": 0.65}


def _runs(pr: list[float], f1: list[float]) -> list[dict]:
    return [{"seed": i, "pr_auc": p, "f1": f} for i, (p, f) in enumerate(zip(pr, f1, strict=True))]


PR = [0.600, 0.610, 0.590, 0.595, 0.595, 0.640, 0.640, 0.640, 0.640, 0.640]
F1 = [0.650, 0.660, 0.640, 0.650, 0.650, 0.700, 0.700, 0.700, 0.700, 0.700]


def test_ten_seeds_with_the_champions_first() -> None:
    assert noise.SEEDS == tuple(range(10))


def test_the_spread_is_the_sample_standard_deviation_over_every_seed() -> None:
    got = noise.build_summary(_runs(PR, F1), CHAMPION)
    assert got["pr_auc"]["n"] == 10
    assert got["pr_auc"]["mean"] == pytest.approx(statistics.fmean(PR))
    assert got["pr_auc"]["std"] == pytest.approx(statistics.stdev(PR))  # n - 1
    assert (got["pr_auc"]["min"], got["pr_auc"]["max"]) == (0.590, 0.640)
    want_z = (0.60 - statistics.fmean(PR)) / statistics.stdev(PR)
    assert got["pr_auc"]["champion_minus_mean_in_std"] == pytest.approx(want_z)


def test_the_no_change_control_uses_the_gates_five_seeds_only() -> None:
    got = noise.no_change_control(_runs(PR, F1), CHAMPION)
    assert got["seeds"] == [0, 1, 2, 3, 4]
    assert got["pr_auc"]["mean"] == pytest.approx(0.598)
    assert got["pr_auc"]["margin"] == pytest.approx(-0.002)
    assert got["pr_auc"]["passes"] is True  # exactly at the tolerance
    assert got["f1"]["margin"] == pytest.approx(0.0)
    assert got["passes_both_metric_checks"] is True


def test_the_no_change_control_can_fail() -> None:
    pr = [0.600, 0.590, 0.590, 0.590, 0.590, 0.7, 0.7, 0.7, 0.7, 0.7]
    got = noise.no_change_control(_runs(pr, F1), CHAMPION)
    assert got["pr_auc"]["passes"] is False and got["passes_both_metric_checks"] is False


def test_a_seed_zero_that_does_not_reproduce_the_champion_stops_the_run() -> None:
    noise.check_reproduces(0.6046409300258362, 0.6046409300258362)
    with pytest.raises(RuntimeError, match="reproduce"):
        noise.check_reproduces(0.6046, 0.6046409300258362)


def test_every_seed_must_be_there() -> None:
    with pytest.raises(RuntimeError, match="seeds"):
        noise.build_summary(_runs(PR, F1)[:9], CHAMPION)
