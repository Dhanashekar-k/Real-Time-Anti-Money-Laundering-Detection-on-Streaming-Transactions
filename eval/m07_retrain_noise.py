"""How far a retrain moves on the gate set when only the seed changes (M07, D73).

    uv run python -m eval.m07_retrain_noise                          (once; it will not overwrite)

The method was fixed in D73 before this ran: the champion's recipe and training rows, seeds 0 to 9,
PR-AUC and F1 at the bank thresholds on the gate set, every seed reported. Seed 0 must reproduce
the champion's recorded PR-AUC, which shows the rows and recipe are the champion's. No model is
registered and nothing in the registry or a database changes.

`no_change_control` is what gate rule 2 says about its own five seeds on the champion's own rows:
the verdict on a retrain that adds nothing.

This measures seed noise only: not the gate set's sampling noise, and not what adding a row does.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import time
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
from sklearn.metrics import average_precision_score

from batch.spark import common
from features.spec import load_spec
from ml import data, promote, retrain, train

SEEDS = tuple(range(10))
REPRODUCE_TOLERANCE = 1e-9
_SLACK = 1e-12


def check_reproduces(got: float, recorded: float) -> None:
    if abs(got - recorded) > REPRODUCE_TOLERANCE:
        raise RuntimeError(
            f"seed 0 does not reproduce the champion: PR-AUC {got} against {recorded} recorded"
        )


def build_summary(
    runs: Sequence[Mapping[str, Any]], champion: Mapping[str, float]
) -> dict[str, Any]:
    if [r["seed"] for r in runs] != list(SEEDS):
        raise RuntimeError(f"the method needs the seeds {list(SEEDS)}, all of them, in order")
    out = {}
    for metric in ("pr_auc", "f1"):
        values = [r[metric] for r in runs]
        mean, std = statistics.fmean(values), statistics.stdev(values)
        out[metric] = {
            "n": len(values),
            "mean": mean,
            "std": std,
            "min": min(values),
            "max": max(values),
            "champion": champion[metric],
            "champion_minus_mean": champion[metric] - mean,
            "champion_minus_mean_in_std": (champion[metric] - mean) / std if std else None,
        }
    return out


def no_change_control(
    runs: Sequence[Mapping[str, Any]], champion: Mapping[str, float]
) -> dict[str, Any]:
    seeds = list(promote.gate_seeds(SEEDS[0]))
    chosen = [r for r in runs if r["seed"] in seeds]
    out: dict[str, Any] = {"seeds": seeds}
    for metric, tolerance in (("pr_auc", promote.PR_AUC_TOLERANCE), ("f1", promote.F1_TOLERANCE)):
        mean = statistics.fmean(r[metric] for r in chosen)
        margin = mean - champion[metric]
        out[metric] = {
            "mean": mean,
            "margin": margin,
            "tolerance": tolerance,
            "passes": bool(margin >= -tolerance - _SLACK),
        }
    out["passes_both_metric_checks"] = out["pr_auc"]["passes"] and out["f1"]["passes"]
    return out


def run(ds: str) -> Path:
    prov = common.provenance()
    if prov["git_dirty"]:
        raise RuntimeError("uncommitted code changes: commit first")
    path = common.ROOT / "results" / "M07" / ds / "retrain_noise.json"
    if path.exists():
        raise RuntimeError(f"{path} exists: the measurement runs once (D73)")
    champion_doc = json.loads((common.ROOT / "results" / "M02" / ds / "train.json").read_text())
    features_doc = json.loads((common.ROOT / "results" / "M02" / ds / "features.json").read_text())
    recipe = retrain.recipe_from(champion_doc)
    if recipe.seed != SEEDS[0]:
        raise RuntimeError(f"the champion's seed is {recipe.seed}, the method starts at {SEEDS[0]}")
    spec_version, fx_version = retrain.versions_for_run(load_spec(), features_doc)
    snapshot = train._table_snapshot(ds, "features_tx")
    retrain.check_features_unchanged(champion_doc, snapshot)
    champion_version = str(champion_doc["selection"]["model_version"])
    thresholds_path = common.ROOT / "config" / f"thresholds_{ds}.yaml"
    by_bank = promote.thresholds_from_yaml(thresholds_path, champion_version)

    names = data.feature_names()
    rows = data.read_matrix(ds, "train", burn_in=True)
    y = rows.meta["y"].to_numpy()
    want = (champion_doc["data"]["train_rows"], champion_doc["data"]["train_positives"])
    if (len(y), int(y.sum())) != want:
        raise RuntimeError("these are not the champion's training rows")
    gate = data.read_matrix(ds, "val")
    y_gate, bank = gate.meta["y"].to_numpy(), np.asarray(gate.meta["bank"])

    recorded = champion_doc["selection"]["champion"]["val_pr_auc"]
    runs: list[dict[str, Any]] = []
    started = time.perf_counter()
    for seed in SEEDS:
        fit_started = time.perf_counter()
        booster = retrain.fit_challenger(rows.x, y, names, replace(recipe, seed=seed))
        scores = promote.predict(booster, recipe.rounds - 1, gate.x)
        if not np.isfinite(scores).all():
            raise RuntimeError(f"seed {seed}: non-finite scores on the gate set")
        pr_auc = float(average_precision_score(y_gate, scores))
        if seed == recipe.seed:
            check_reproduces(pr_auc, recorded)  # before any other seed is looked at
        runs.append(
            {
                "seed": seed,
                "pr_auc": pr_auc,
                "f1": promote.f1_at(y_gate, scores, bank, by_bank),
                "seconds": round(time.perf_counter() - fit_started, 1),
            }
        )
        print(json.dumps(runs[-1]), flush=True)
    rows.close()
    gate_rows, gate_positives = len(y_gate), int(y_gate.sum())

    champion = {"pr_auc": runs[0]["pr_auc"], "f1": runs[0]["f1"]}  # seed 0 is the champion
    common.write_json(
        path,
        {
            **prov,
            "dataset": ds,
            "config": {
                "method": "D73: the champion's recipe and training rows, only the seed varying",
                "seeds": list(SEEDS),
                "variant": recipe.variant,
                "rounds": recipe.rounds,
                "params": train.BASE_PARAMS,
                "spec_version": spec_version,
                "fx_version": fx_version,
                "features_tx_snapshot_id": snapshot,
                "train_rows": len(y),
                "train_positives": int(y.sum()),
                "gate_set": {
                    "name": "M1 validation split",
                    "rows": gate_rows,
                    "positives": gate_positives,
                },
                "thresholds": {"source": f"config/{thresholds_path.name}", "by_bank": by_bank},
                "std": "sample standard deviation (n - 1)",
            },
            "champion_version": champion_version,
            "seed_0_reproduces_champions_recorded_pr_auc": True,
            "runs": runs,
            "summary": build_summary(runs, champion),
            "no_change_control": no_change_control(runs, champion),
            "seconds_total": round(time.perf_counter() - started, 1),
        },
    )
    return path


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    print(run(p.parse_args(argv).ds))
    return 0


if __name__ == "__main__":
    sys.exit(main())
