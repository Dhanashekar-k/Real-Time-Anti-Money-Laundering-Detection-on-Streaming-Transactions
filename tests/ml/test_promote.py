"""ml/promote.py: the promotion gate (M07 §3, rule 3: tests first).

All five checks must pass. The tolerances come from the manual: PR-AUC >= champion - 0.002 and
F1 at the bank thresholds >= champion - 0.005, so a pass means "not worse beyond the tolerance",
never "better".
"""

import dataclasses
from pathlib import Path

import numpy as np
import pytest
import xgboost as xgb
import yaml

from ml import promote, registry

pytestmark = pytest.mark.unit

CHAMPION = promote.GateEval(
    pr_auc=0.600, f1=0.500, spec_version=1, fx_version=1, infer_seconds=0.010, finite=True
)


def challenger(**changes) -> promote.GateEval:
    return dataclasses.replace(CHAMPION, **changes)


def failed(decision: promote.Decision) -> list[str]:
    return [c.name for c in decision.checks if not c.passed]


# --- decide ---------------------------------------------------------------------------------------


def test_a_better_model_is_promoted() -> None:
    d = promote.decide(CHAMPION, challenger(pr_auc=0.65, f1=0.55))
    assert d.promote and failed(d) == [] and d.reasons == []
    assert [c.name for c in d.checks] == [
        "pr_auc", "f1_at_bank_thresholds", "versions", "inference_time", "finite_scores",
    ]  # fmt: skip


def test_a_slightly_worse_model_inside_the_tolerance_passes() -> None:
    """A non-inferiority gate: this is why a pass is never reported as an improvement."""
    d = promote.decide(CHAMPION, challenger(pr_auc=0.600 - 0.002, f1=0.500 - 0.005))
    assert d.promote


@pytest.mark.parametrize(
    ("change", "name", "word"),
    [
        ({"pr_auc": 0.600 - 0.0021}, "pr_auc", "PR-AUC"),
        ({"f1": 0.500 - 0.0051}, "f1_at_bank_thresholds", "F1"),
        ({"spec_version": 2}, "versions", "spec_version"),
        ({"fx_version": 2}, "versions", "fx_version"),
        ({"infer_seconds": 0.0151}, "inference_time", "inference"),
        ({"finite": False}, "finite_scores", "NaN"),
    ],
)
def test_each_check_alone_rejects_and_says_why(change: dict, name: str, word: str) -> None:
    d = promote.decide(CHAMPION, challenger(**change))
    assert not d.promote and failed(d) == [name]
    assert len(d.reasons) == 1 and word in d.reasons[0]


def test_one_and_a_half_times_the_champions_time_still_passes() -> None:
    assert promote.decide(CHAMPION, challenger(infer_seconds=0.015)).promote


@pytest.mark.parametrize("metric", ["pr_auc", "f1"])
def test_a_metric_that_could_not_be_computed_fails_its_check(metric: str) -> None:
    for value in (None, float("nan")):
        d = promote.decide(CHAMPION, challenger(**{metric: value}))
        assert not d.promote


# --- evaluation on real boosters ------------------------------------------------------------------


def _data(n: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    rng = np.random.default_rng(seed)
    x = rng.normal(size=(n, 6)).astype(np.float32)
    logit = 2.0 * x[:, 0] - 1.5 * x[:, 1] + x[:, 2] * x[:, 3] - 3.0
    y = (rng.random(n) < 1 / (1 + np.exp(-logit))).astype(np.int8)
    bank = np.where(rng.random(n) < 0.5, "A", "B")
    return x, y, bank


def _train(rounds: int) -> xgb.Booster:
    x, y, _ = _data(6000, 1)
    return xgb.train(
        {"objective": "binary:logistic", "max_depth": 4, "eta": 0.1, "seed": 0},
        xgb.DMatrix(x, y),
        num_boost_round=rounds,
    )


THRESHOLDS = {"A": 0.35, "B": 0.40}


def _evaluate(booster: xgb.Booster, rounds: int) -> promote.GateEval:
    x, y, bank = _data(4000, 2)
    return promote.evaluate(
        booster, rounds - 1, x, y, bank, THRESHOLDS, spec_version=1, fx_version=1,
        infer_seconds=0.01,
    )  # fmt: skip


def test_a_deliberately_worse_model_of_5_trees_is_rejected() -> None:
    champion, weak = _evaluate(_train(60), 60), _evaluate(_train(5), 5)
    d = promote.decide(champion, weak)
    assert not d.promote and "pr_auc" in failed(d)
    assert promote.decide(weak, champion).promote  # and the other way round it is promoted


def test_f1_uses_each_rows_own_bank_threshold() -> None:
    x = np.zeros((4, 1), dtype=np.float32)
    y = np.array([1, 1, 0, 0])
    bank = np.array(["A", "B", "A", "B"])
    got = promote.f1_at(y, np.array([0.5, 0.5, 0.5, 0.1]), bank, {"A": 0.4, "B": 0.6})
    # alerts: A 0.5 (tp), B 0.5 below 0.6 (fn), A 0.5 (fp), B 0.1 no
    assert got == pytest.approx(2 * 1 / (2 * 1 + 1 + 1))
    assert len(x) == 4


def test_a_bank_without_a_threshold_is_an_error() -> None:
    with pytest.raises(KeyError, match="C"):
        promote.f1_at(np.array([1]), np.array([0.9]), np.array(["C"]), {"A": 0.4})


def test_non_finite_scores_are_reported_not_crashed_on() -> None:
    class Broken:
        def inplace_predict(self, x, **_kw):
            out = np.full(len(x), 0.2)
            out[3] = np.nan
            return out

    x, y, bank = _data(100, 3)
    got = promote.evaluate(
        Broken(), 0, x, y, bank, THRESHOLDS, spec_version=1, fx_version=1, infer_seconds=0.01
    )
    assert got.finite is False and got.pr_auc is None and got.f1 is None


# --- timing ---------------------------------------------------------------------------------------


def test_timing_alternates_the_two_models_and_takes_medians() -> None:
    calls: list[str] = []
    now = [0.0]
    cost = {"champion": iter([9, 1, 2, 30, 2, 2]), "challenger": iter([9, 3, 3, 3, 40, 3])}

    def runner(name: str):
        def run() -> None:
            calls.append(name)
            now[0] += next(cost[name])

        return run

    got = promote.time_pair(
        runner("champion"), runner("challenger"), repeats=5, clock=lambda: now[0]
    )
    assert calls[:2] == ["champion", "challenger"]  # one warm-up each, not counted
    assert calls[2:6] == ["champion", "challenger", "challenger", "champion"]
    assert got.champion_median == 2 and got.challenger_median == 3
    assert len(got.champion) == len(got.challenger) == 5


# --- thresholds -----------------------------------------------------------------------------------


def _thr_file(tmp_path: Path, model_version: str) -> Path:
    path = tmp_path / "thresholds_hi_small.yaml"
    banks = {b: {"f1_optimal": {"threshold": v}} for b, v in THRESHOLDS.items()}
    path.write_text(
        yaml.safe_dump(
            {"meta": {"dataset": "hi_small", "model_version": model_version}, "banks": banks}
        )
    )
    return path


def test_yaml_thresholds_are_only_used_for_the_model_they_were_tuned_for(tmp_path: Path) -> None:
    assert promote.thresholds_from_yaml(_thr_file(tmp_path, "3"), "3") == THRESHOLDS
    with pytest.raises(RuntimeError, match="tuned for"):
        promote.thresholds_from_yaml(_thr_file(tmp_path, "3"), "7")


# --- applying the decision ------------------------------------------------------------------------


class FakeClient:
    def __init__(self) -> None:
        self.aliases: list[tuple[str, str, str]] = []
        self.tags: dict[tuple[str, str], str] = {}

    def set_registered_model_alias(self, name: str, alias: str, version: str) -> None:
        self.aliases.append((name, alias, version))

    def set_model_version_tag(self, name: str, version: str, key: str, value: str) -> None:
        self.tags[(version, key)] = value


def test_promote_moves_only_serving_alias() -> None:
    """champion_hi_small stays on v3: M02 and M06 verify against it (D50)."""
    client = FakeClient()
    promote.apply(client, "7", promote.decide(CHAMPION, challenger(pr_auc=0.7)), dry_run=False)
    assert client.aliases == [(registry.MODEL_NAME, "champion", "7")]
    assert client.tags[("7", "gate")] == "passed"
    assert not any(alias.startswith("champion_") for _, alias, _ in client.aliases)


def test_a_rejection_keeps_the_champion_and_logs_the_reasons_as_tags() -> None:
    client = FakeClient()
    decision = promote.decide(CHAMPION, challenger(pr_auc=0.1, spec_version=2))
    promote.apply(client, "7", decision, dry_run=False)
    assert client.aliases == []
    assert client.tags[("7", "gate")] == "rejected"
    assert "PR-AUC" in client.tags[("7", "gate_reasons")]
    assert "spec_version" in client.tags[("7", "gate_reasons")]


def test_a_dry_run_changes_nothing_in_the_registry() -> None:
    client = FakeClient()
    promote.apply(client, "7", promote.decide(CHAMPION, challenger()), dry_run=True)
    assert client.aliases == [] and client.tags == {}
