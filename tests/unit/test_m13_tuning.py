"""M13 tuning study (D95): the search space, the gain rule, the median-seed rule, the records."""

import math

import numpy as np
import optuna
import pytest
import xgboost as xgb

from eval import m13_tuning as mt

pytestmark = pytest.mark.unit
optuna.logging.set_verbosity(optuna.logging.WARNING)


def test_the_search_space_is_the_one_d95_registered() -> None:
    study = optuna.create_study(sampler=optuna.samplers.TPESampler(seed=mt.SAMPLER_SEED))
    seen: list[dict] = []

    def objective(trial: optuna.Trial) -> float:
        seen.append(mt.sample_params(trial, 1000.0))
        return 0.0

    study.optimize(objective, n_trials=60)
    for p in seen:
        assert 4 <= p["max_depth"] <= 10
        assert 0.02 <= p["eta"] <= 0.3
        assert 1 <= p["min_child_weight"] <= 50
        assert 0.5 <= p["subsample"] <= 1.0 and 0.5 <= p["colsample_bytree"] <= 1.0
        assert 0 <= p["gamma"] <= 5
        assert 1e-3 <= p["reg_lambda"] <= 10 and 1e-3 <= p["reg_alpha"] <= 10
        assert p["scale_pos_weight"] in (1.0, math.sqrt(1000.0))
        assert p["seed"] == 0 and p["objective"] == "binary:logistic"
        assert p["eval_metric"] == "aucpr" and p["tree_method"] == "hist"
    assert {p["scale_pos_weight"] for p in seen} == {1.0, math.sqrt(1000.0)}


def test_the_same_sampler_seed_gives_the_same_trials() -> None:
    def run() -> list[dict]:
        study = optuna.create_study(sampler=optuna.samplers.TPESampler(seed=mt.SAMPLER_SEED))
        out: list[dict] = []
        study.optimize(lambda t: (out.append(mt.sample_params(t, 50.0)), 0.0)[1], n_trials=15)
        return out

    assert run() == run()


def test_the_gain_rule_needs_015_above_the_baseline_mean() -> None:
    base = 0.6045094324346361
    needed = base + 0.015
    five = [needed + d for d in (-0.01, -0.005, 0.0, 0.005, 0.01)]
    assert mt.verdict(five, base)["passed"] is True  # mean == needed up to float error
    just_short = [v - 1e-6 for v in five]
    assert mt.verdict(just_short, base)["passed"] is False
    v = mt.verdict([0.60, 0.61, 0.62, 0.63, 0.64], base)
    assert v["std_sample"] == pytest.approx(np.std([0.60, 0.61, 0.62, 0.63, 0.64], ddof=1))
    assert v["required_mean"] == pytest.approx(base + 0.015)
    assert v["passed"] is True


def test_the_tuned_model_is_the_median_seed_not_the_best() -> None:
    assert mt.median_seed({0: 0.61, 1: 0.70, 2: 0.65, 3: 0.60, 4: 0.64}) == 4
    assert mt.median_seed({0: 0.5, 1: 0.5, 2: 0.9}) == 1  # ties by seed number


def test_a_fit_follows_the_train_py_rule_and_a_pruned_trial_is_recorded() -> None:
    rng = np.random.default_rng(0)
    x = rng.normal(size=(3000, 6)).astype(np.float32)
    y = (x[:, 0] + rng.normal(size=3000) > 1.5).astype(np.float32)
    dtrain = xgb.QuantileDMatrix(x[:2000], y[:2000])
    dval = xgb.QuantileDMatrix(x[2000:], y[2000:], ref=dtrain)
    from ml.train import BASE_PARAMS

    booster, facts = mt.fit({**BASE_PARAMS, "seed": 0}, dtrain, dval, y[2000:])
    assert facts["best_iteration"] < mt.MAX_ROUNDS and 0.0 < facts["val_pr_auc"] <= 1.0
    assert facts["rounds_trained"] == facts["best_iteration"] + 1 + mt.EARLY_STOPPING_ROUNDS

    study = optuna.create_study()

    def objective(trial: optuna.Trial) -> float:
        mt.sample_params(trial, 100.0)
        trial.set_user_attr("seconds", 1.5)
        if trial.number == 1:
            trial.report(0.3, 60)
            raise optuna.TrialPruned()
        trial.set_user_attr("best_iteration", 7)
        return 0.5

    study.optimize(objective, n_trials=2)
    done, pruned = (mt.trial_record(t, 100.0) for t in study.trials)
    assert done["state"] == "COMPLETE" and done["value"] == 0.5 and done["best_iteration"] == 7
    assert pruned["state"] == "PRUNED" and pruned["value"] is None
    assert pruned["last_intermediate_round"] == 60 and pruned["last_intermediate_aucpr"] == 0.3
    assert pruned["settings"]["scale_pos_weight"] in (1.0, 10.0)  # resolved, not the label
    assert set(pruned["settings"]) >= {"max_depth", "eta", "objective", "seed"}
