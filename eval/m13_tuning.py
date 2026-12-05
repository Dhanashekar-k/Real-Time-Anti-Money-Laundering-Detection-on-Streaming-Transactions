"""M13: hyperparameter tuning study on HI-Medium validation PR-AUC (D95). Local, $0, no AWS.

    uv run python -m eval.m13_tuning search    # 40 Optuna trials -> results/M13/hi_medium/tuning.json
    uv run python -m eval.m13_tuning confirm   # the best trial's settings x seeds 0-4 -> confirm.json

The protocol is D95 (written before the first trial). The rows, the matrices and the fit rule are
`ml/train.py`'s: HI-Medium train with the burn-in rule and validation, fed in 500,000-row batches in
tx_id order, early stopping 50 rounds on validation `aucpr`, at most 1000 rounds. The objective is
the validation PR-AUC (`average_precision_score` at the best iteration). No test row and no HI-Large
row is read; nothing is registered; the shipped models do not change. The study is stored in
SQLite (`var/m13/study.db`) so an interrupted `search` resumes and still stops at 40 trials.
"""

# ruff: noqa: E501
from __future__ import annotations

import argparse
import json
import math
import statistics
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
DS = "hi_medium"
OUT = ROOT / "results" / "M13" / DS
WORK = ROOT / "var" / "m13"
SAMPLER_SEED = 13
N_TRIALS = 40
XGB_SEED_IN_TRIALS = 0
CONFIRM_SEEDS = (0, 1, 2, 3, 4)
GAIN_MARGIN = 0.015  # one baseline seed std (D95)
MAX_ROUNDS = 1000
EARLY_STOPPING_ROUNDS = 50
PRUNER_STARTUP, PRUNER_WARMUP = 5, 50
STUDY_NAME = "m13-hi-medium"
SPW_CHOICES = ("1", "sqrt_neg_over_pos")


def sample_params(trial: Any, neg_over_pos: float) -> dict[str, Any]:
    """The D95 search space, on top of `ml/train.py`'s BASE_PARAMS."""
    from ml.train import BASE_PARAMS

    spw = trial.suggest_categorical("scale_pos_weight", list(SPW_CHOICES))
    return {
        **BASE_PARAMS,
        "seed": XGB_SEED_IN_TRIALS,
        "max_depth": trial.suggest_int("max_depth", 4, 10),
        "eta": trial.suggest_float("eta", 0.02, 0.3, log=True),
        "min_child_weight": trial.suggest_float("min_child_weight", 1.0, 50.0, log=True),
        "subsample": trial.suggest_float("subsample", 0.5, 1.0),
        "colsample_bytree": trial.suggest_float("colsample_bytree", 0.5, 1.0),
        "gamma": trial.suggest_float("gamma", 0.0, 5.0),
        "reg_lambda": trial.suggest_float("reg_lambda", 1e-3, 10.0, log=True),
        "reg_alpha": trial.suggest_float("reg_alpha", 1e-3, 10.0, log=True),
        "scale_pos_weight": 1.0 if spw == "1" else math.sqrt(neg_over_pos),
    }


def resolved_params(frozen: Any, neg_over_pos: float) -> dict[str, Any]:
    """A finished trial's settings as `xgb.train` got them (re-derived from its recorded params)."""
    from ml.train import BASE_PARAMS

    p = frozen.params
    return {
        **BASE_PARAMS,
        "seed": XGB_SEED_IN_TRIALS,
        **{k: p[k] for k in (
            "max_depth", "eta", "min_child_weight", "subsample", "colsample_bytree",
            "gamma", "reg_lambda", "reg_alpha",
        )},
        "scale_pos_weight": 1.0 if p["scale_pos_weight"] == "1" else math.sqrt(neg_over_pos),
    }  # fmt: skip


def pruning_callback(trial: Any) -> Any:
    """Report the validation aucpr after every round; raise TrialPruned when the median rule says so."""
    import optuna
    import xgboost as xgb

    class Prune(xgb.callback.TrainingCallback):
        def after_iteration(self, model: Any, epoch: int, evals_log: Mapping[str, Any]) -> bool:
            trial.report(float(evals_log["val"]["aucpr"][-1]), epoch)
            if trial.should_prune():
                raise optuna.TrialPruned()
            return False

    return Prune()


def fit(
    params: Mapping[str, Any],
    dtrain: Any,
    dval: Any,
    y_val: np.ndarray,
    callbacks: list | None = None,
) -> tuple[Any, dict[str, Any]]:
    """One fit by `ml/train.py`'s rule; returns the booster and its facts."""
    import xgboost as xgb
    from sklearn.metrics import average_precision_score

    started = time.perf_counter()
    booster = xgb.train(
        dict(params), dtrain, num_boost_round=MAX_ROUNDS, evals=[(dval, "val")],
        early_stopping_rounds=EARLY_STOPPING_ROUNDS, verbose_eval=False, callbacks=callbacks or [],
    )  # fmt: skip
    best = int(booster.best_iteration)
    scores = booster.predict(dval, iteration_range=(0, best + 1))
    return booster, {
        "val_pr_auc": float(average_precision_score(y_val, scores)),
        "best_iteration": best,
        "rounds_trained": int(booster.num_boosted_rounds()),
        "seconds": round(time.perf_counter() - started, 1),
    }


def verdict(five_seed_pr_auc: Sequence[float], baseline_mean: float) -> dict[str, Any]:
    """The D95 gain rule: pass iff the five-seed mean is at least GAIN_MARGIN above the baseline's."""
    mean = statistics.fmean(five_seed_pr_auc)
    return {
        "mean": mean,
        "std_sample": statistics.stdev(five_seed_pr_auc),
        "baseline_mean": baseline_mean,
        "required_mean": baseline_mean + GAIN_MARGIN,
        "gain": mean - baseline_mean,
        "passed": bool(mean - baseline_mean >= GAIN_MARGIN),
    }


def median_seed(results: Mapping[int, float]) -> int:
    """The seed with the median validation PR-AUC (`ml/train.py`'s champion rule: sorted, middle)."""
    ranked = sorted(results.items(), key=lambda kv: (kv[1], kv[0]))
    return ranked[len(ranked) // 2][0]


def trial_record(t: Any, neg_over_pos: float) -> dict[str, Any]:
    done = t.state.name == "COMPLETE"
    last = max(t.intermediate_values) if t.intermediate_values else None
    return {
        "number": t.number,
        "state": t.state.name,
        "settings": resolved_params(t, neg_over_pos) if len(t.params) == 9 else dict(t.params),
        "value": t.value if done else None,
        "value_kind": "validation PR-AUC at the best iteration" if done else (
            "pruned: no final value; last intermediate validation aucpr below"
        ),
        "last_intermediate_round": last,
        "last_intermediate_aucpr": t.intermediate_values[last] if last is not None else None,
        "best_iteration": t.user_attrs.get("best_iteration"),
        "rounds_trained": t.user_attrs.get("rounds_trained"),
        "seconds": t.user_attrs.get("seconds"),
    }  # fmt: skip


def build_matrices() -> dict[str, Any]:
    """HI-Medium train (burn-in) and validation as `ml/train.py` builds them; built once."""
    import shutil

    import xgboost as xgb

    from batch.spark import common
    from ml import data
    from ml.train import ITER_BATCH_ROWS, ChunkIter

    common.require_data_root()
    names = data.feature_names()
    spill = common.DATA_ROOT / "tmp" / "m13_spill"
    shutil.rmtree(spill, ignore_errors=True)
    try:
        tr = data.read_matrix(DS, "train", burn_in=True, spill_to=spill / "train.npy")
        y_train = tr.meta["y"].to_numpy()
        n_pos, n_neg = int(y_train.sum()), int((y_train == 0).sum())
        dtrain = xgb.QuantileDMatrix(ChunkIter(tr.x, y_train, names, ITER_BATCH_ROWS))
        tr.close()
        va = data.read_matrix(DS, "val", spill_to=spill / "val.npy")
        y_val = va.meta["y"].to_numpy()
        dval = xgb.QuantileDMatrix(ChunkIter(va.x, y_val, names, ITER_BATCH_ROWS), ref=dtrain)
        va.close()
    finally:
        shutil.rmtree(spill, ignore_errors=True)
    return {
        "dtrain": dtrain, "dval": dval, "y_val": y_val, "neg_over_pos": n_neg / n_pos,
        "train_rows": n_pos + n_neg, "train_positives": n_pos, "val_rows": int(len(y_val)),
    }  # fmt: skip


def make_study(storage: str | None = None) -> Any:
    import optuna

    WORK.mkdir(parents=True, exist_ok=True)
    return optuna.create_study(
        study_name=STUDY_NAME,
        direction="maximize",
        sampler=optuna.samplers.TPESampler(seed=SAMPLER_SEED),
        pruner=optuna.pruners.MedianPruner(
            n_startup_trials=PRUNER_STARTUP, n_warmup_steps=PRUNER_WARMUP
        ),
        storage=storage or f"sqlite:///{WORK / 'study.db'}",
        load_if_exists=True,
    )


def objective_for(m: Mapping[str, Any]) -> Any:
    def objective(trial: Any) -> float:
        params = sample_params(trial, m["neg_over_pos"])
        _, facts = fit(params, m["dtrain"], m["dval"], m["y_val"], [pruning_callback(trial)])
        for k in ("best_iteration", "rounds_trained", "seconds"):
            trial.set_user_attr(k, facts[k])
        print(f"trial {trial.number}: val PR-AUC {facts['val_pr_auc']:.4f} "
              f"best_iteration {facts['best_iteration']} {facts['seconds']}s", flush=True)  # fmt: skip
        return facts["val_pr_auc"]

    return objective


def search() -> int:
    import optuna

    from batch.spark import common

    optuna.logging.set_verbosity(optuna.logging.WARNING)
    study = make_study()
    for t in study.trials:  # a trial left RUNNING by a killed process is recorded as FAIL
        if t.state.name == "RUNNING":
            study.tell(t.number, state=optuna.trial.TrialState.FAIL)
    m = build_matrices()
    done = len([t for t in study.trials if t.state.name in ("COMPLETE", "PRUNED")])
    if done < N_TRIALS:
        study.optimize(objective_for(m), n_trials=N_TRIALS - done)
    trials = [trial_record(t, m["neg_over_pos"]) for t in study.trials]
    complete = [t for t in study.trials if t.state.name == "COMPLETE"]
    best = max(complete, key=lambda t: (t.value, -t.number))
    OUT.mkdir(parents=True, exist_ok=True)
    common.write_json(
        OUT / "tuning.json",
        {
            "check": "M13 tuning study on HI-Medium validation PR-AUC (D95)",
            "dataset": DS,
            "sampler": f"TPESampler(seed={SAMPLER_SEED})",
            "pruner": f"MedianPruner(n_startup_trials={PRUNER_STARTUP}, n_warmup_steps={PRUNER_WARMUP})",
            "n_trials": len(trials),
            "states": {s: sum(t["state"] == s for t in trials) for s in {t["state"] for t in trials}},
            "train_rows": m["train_rows"], "train_positives": m["train_positives"],
            "val_rows": m["val_rows"], "neg_over_pos": m["neg_over_pos"],
            "best_trial": best.number, "best_value": best.value,
            "trials": trials,
            **common.provenance(),
        },
    )  # fmt: skip
    print(f"best trial {best.number}: validation PR-AUC {best.value:.4f}; {len(trials)} trials")
    return 0


def confirm() -> int:
    from batch.spark import common

    tuning = json.loads((OUT / "tuning.json").read_text())
    best = next(t for t in tuning["trials"] if t["number"] == tuning["best_trial"])
    params = best["settings"]
    base_doc = json.loads((ROOT / "results" / "M02" / DS / "train.json").read_text())
    base_mean, base_std = base_doc["variants"]["unweighted"]["val_pr_auc_mean_std"]
    base_seeds = [s["val_pr_auc"] for s in base_doc["variants"]["unweighted"]["seeds"]]
    m = build_matrices()
    models = WORK / "models"
    models.mkdir(parents=True, exist_ok=True)
    runs: dict[int, dict[str, Any]] = {}
    for seed in CONFIRM_SEEDS:
        booster, facts = fit({**params, "seed": seed}, m["dtrain"], m["dval"], m["y_val"])
        booster.save_model(models / f"tuned-seed{seed}.ubj")
        runs[seed] = facts
        print(f"seed {seed}: val PR-AUC {facts['val_pr_auc']:.4f} "
              f"best_iteration {facts['best_iteration']} {facts['seconds']}s", flush=True)  # fmt: skip
    pr = {s: r["val_pr_auc"] for s, r in runs.items()}
    result = verdict(list(pr.values()), base_mean)
    seeds_1_4 = [pr[s] for s in CONFIRM_SEEDS if s != 0]
    doc = {
        "check": "M13 confirmation: the best trial's settings x seeds 0-4 against the baseline (D95)",
        "dataset": DS,
        "best_trial": tuning["best_trial"],
        "settings": params,
        "seeds": [{"seed": s, **r} for s, r in runs.items()],
        "tuned": result,
        "baseline": {
            "source": "results/M02/hi_medium/train.json, variant unweighted, seeds 0-4",
            "val_pr_auc_by_seed": base_seeds, "mean": base_mean, "std_sample": base_std,
        },
        "descriptive_not_part_of_the_rule": {
            "mean_of_seeds_1_to_4": statistics.fmean(seeds_1_4),
            "why": "seed 0 is the seed the search selected on",
        },
        "median_seed_would_be_T": median_seed(pr),
        "verdict": "PASS: stop and ask the owner before the test read" if result["passed"]
        else "no gain beyond seed noise",
        **common.provenance(),
    }  # fmt: skip
    OUT.mkdir(parents=True, exist_ok=True)
    common.write_json(OUT / "confirm.json", doc)
    print(f"tuned mean {result['mean']:.4f} (std {result['std_sample']:.4f}) vs baseline "
          f"{base_mean:.4f} (std {base_std:.4f}): gain {result['gain']:+.4f}, needs "
          f"{GAIN_MARGIN}; {doc['verdict']}")  # fmt: skip
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("step", choices=["search", "confirm"])
    args = p.parse_args(argv)
    return search() if args.step == "search" else confirm()


if __name__ == "__main__":
    raise SystemExit(main())
