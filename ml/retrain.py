"""Train a challenger on a stored training set (M07 §3, step 4).

    uv run python -m ml.retrain --ds hi_small --build-id <id> [--test-access]

The recipe is the champion's, fixed: the variant and seed of `results/M02/<ds>/train.json` and
`best_iteration + 1` boosting rounds. There is no validation set and no early stopping, so the
challenger never sees the promotion gate's set (D71). With no new rows it reproduces the
champion's trees, which is the control for the whole loop.

This is NOT `ml.train.run`: it moves no champion alias and writes nothing under results/M02/. It
registers a model version, points `challenger` at it and writes
`results/M07/<ds>/retrain/<build_id>/{train,baseline_dist}.json`. `ml.promote` decides what happens
next.

It refuses to run on a dirty tree (a version trained from uncommitted code can never be attested),
and if `features_tx` is not the snapshot the champion was trained on. A build whose ground truth
reaches the test period holds test-period labels, so loading it needs `--test-access` and is logged
through `eval.holdout_gate`.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import xgboost as xgb
from sklearn.metrics import average_precision_score, roc_auc_score

from batch.spark import build_training_set as bts
from batch.spark import common
from eval import holdout_gate
from ml import data, drift_baseline, metrics, registry, thresholds, train

READER = "ml.retrain"


@dataclass(frozen=True)
class Recipe:
    variant: str
    seed: int
    rounds: int


def recipe_from(champion_doc: Mapping[str, Any]) -> Recipe:
    selection = champion_doc["selection"]
    champion = selection["champion"]
    return Recipe(selection["variant"], int(champion["seed"]), int(champion["best_iteration"]) + 1)


def fit_challenger(
    x: Any,
    y: np.ndarray,
    names: list[str],
    recipe: Recipe,
    batch_rows: int = train.ITER_BATCH_ROWS,
) -> xgb.Booster:
    """`recipe.rounds` rounds on all of (x, y), fed as `ml.train` feeds the champion."""
    y = np.asarray(y)
    n_pos, n_neg = int((y == 1).sum()), int((y == 0).sum())
    if not n_pos or not n_neg:
        raise ValueError(f"the training set has {n_pos} positives and {n_neg} negatives")
    dtrain = xgb.QuantileDMatrix(train.ChunkIter(x, y, names, batch_rows))
    booster = xgb.train(
        train.params_for(recipe.variant, recipe.seed, n_neg / n_pos),
        dtrain,
        num_boost_round=recipe.rounds,
    )
    # early stopping would have set this; the scorer refuses a model without it, and serves 0..best
    booster.set_attr(best_iteration=str(recipe.rounds - 1))
    return booster


# --- checks on the inputs -------------------------------------------------------------------------


def check_build(rows: pd.DataFrame, build_doc: Mapping[str, Any]) -> None:
    if len(rows) != build_doc["rows"]:
        raise RuntimeError(f"the table holds {len(rows)} rows, the build made {build_doc['rows']}")
    if bts.content_hash(rows) != build_doc["content_sha256"]:
        raise RuntimeError("the table's content differs from the hash the builder recorded")


def check_features_unchanged(champion_doc: Mapping[str, Any], snapshot_now: int | None) -> None:
    trained_on = champion_doc["data"]["features_tx_snapshot_id"]
    if snapshot_now != trained_on:
        raise RuntimeError(
            f"features_tx is at snapshot {snapshot_now}; the champion was trained on {trained_on}. "
            "A challenger on other features cannot be compared with it."
        )


def record_test_labels(build_doc: Mapping[str, Any], access: Any) -> None:
    """Call BEFORE loading a build: logs it if its ground truth includes test-period rows."""
    test_rows = int(build_doc["test_period_ground_truth_rows"])
    if test_rows:
        holdout_gate.record_derived_read(
            access, what=f"build {build_doc['build_id']}", test_rows=test_rows
        )


def build_tags(build_doc: Mapping[str, Any]) -> dict[str, str]:
    """The MLflow tags of a retrained version: where its labels came from."""
    tags = {
        "build_id": build_doc["build_id"],
        "as_of": build_doc["config"]["as_of"],
        "label_delay_days": str(build_doc["config"]["label_delay_days"]),
        "test_period_ground_truth_rows": str(build_doc["test_period_ground_truth_rows"]),
    }
    for source in (bts.GROUND_TRUTH, bts.ANALYST):
        block = build_doc["by_source"].get(source, {})
        tags[f"rows_{source}"] = str(block.get("rows", 0))
        tags[f"positives_{source}"] = str(block.get("positives", 0))
    return tags


def load_build_rows(ds: str, build_id: str) -> pd.DataFrame:
    """One build, read through the Iceberg catalog (the table has a snapshot per build)."""
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.expressions import EqualTo

    catalog = SqlCatalog("lake", uri=common.pyiceberg_uri(), warehouse=f"file://{common.WAREHOUSE}")
    table = catalog.load_table(f"aml_{ds}.training_examples")
    arrow = table.scan(
        row_filter=EqualTo("build_id", build_id), selected_fields=tuple(bts.COLUMNS)
    ).to_arrow()
    frame = arrow.to_pandas()[bts.COLUMNS]
    frame["label_source"] = frame["label_source"].astype(str)
    return frame.sort_values("tx_id", ignore_index=True)


# --- the run --------------------------------------------------------------------------------------


def run(ds: str, build_id: str, *, test_access: bool, results_root: Path | None = None) -> Path:
    import mlflow
    import mlflow.xgboost
    from mlflow import MlflowClient

    if ds != registry.SCORER_DATASET:
        raise ValueError(f"only the serving dataset {registry.SCORER_DATASET} is retrained (M07)")
    prov = common.provenance()
    if prov["git_dirty"]:
        raise RuntimeError(
            "uncommitted code changes: a version trained now could never be attested"
        )
    started = time.perf_counter()
    m07 = (results_root or common.ROOT / "results" / "M07") / ds
    champion_doc = json.loads((common.ROOT / "results" / "M02" / ds / "train.json").read_text())
    build_doc = json.loads((m07 / "builds" / f"{build_id}.json").read_text())
    if build_doc["dataset"] != ds or build_doc["build_id"] != build_id or build_doc["git_dirty"]:
        raise RuntimeError(f"build {build_id}: wrong dataset or id, or built from a dirty tree")
    recipe = recipe_from(champion_doc)
    snapshot = train._table_snapshot(ds, "features_tx")
    check_features_unchanged(champion_doc, snapshot)

    access = None
    if test_access:
        access = holdout_gate.open_access(
            READER, ds, f"M07 retrain on training set {build_id}", final=True
        )
    record_test_labels(build_doc, access)  # before the labels are loaded
    rows = load_build_rows(ds, build_id)
    check_build(rows, build_doc)

    names = data.feature_names()
    spill = common.DATA_ROOT / "tmp" / f"retrain_{ds}"
    shutil.rmtree(spill, ignore_errors=True)
    try:
        matrix = data.read_examples_matrix(ds, rows, spill_to=spill / "train.npy")
        y = matrix.meta["y"].to_numpy()
        feature_part = drift_baseline.feature_distributions(matrix.x, names)
        booster = fit_challenger(matrix.x, y, names, recipe)
        window = {
            "from": _iso(int(matrix.meta["event_ts_ms"].min())),
            "to": _iso(int(matrix.meta["event_ts_ms"].max())),
        }
        matrix.close()
    finally:
        shutil.rmtree(spill, ignore_errors=True)

    # the gate set, for the drift baseline and the record (nothing is chosen with it)
    val = data.read_matrix(ds, "val")
    best = recipe.rounds - 1
    scores = booster.inplace_predict(val.x, iteration_range=(0, best + 1))
    y_val = val.meta["y"].to_numpy()
    val_frame = pd.DataFrame(
        {"bank": val.meta["bank"], "y": y_val, "score": scores, "ts": val.meta["event_ts_ms"]}
    )
    per_bank = thresholds.per_bank(val_frame, train.K_ALERTS_PER_DAY)
    alerts_per_day = {
        f"bank_{str(bank).lower()}": metrics.alerts_per_day(
            g["ts"].to_numpy(), g["score"].to_numpy() >= per_bank[str(bank)]["budget"]["threshold"]
        )
        for bank, g in val_frame.groupby("bank", sort=True)
    }
    spec_version = int(champion_doc["config"]["spec_version"])
    fx_version = int(champion_doc["config"]["fx_version"])
    baseline = drift_baseline.assemble(
        feature_part,
        val_scores=scores,
        alerts_per_day=alerts_per_day,
        # the dtype the edges were computed from, so a monitor bins the same way (D49)
        meta={"ds": ds, "spec_version": spec_version, "value_dtype": "float32"},
        window=window,
    )
    val_pr_auc = float(average_precision_score(y_val, scores))
    val_roc_auc = float(roc_auc_score(y_val, scores))
    positives = int(y.sum())

    params = {
        **train.BASE_PARAMS,
        "variant": recipe.variant,
        "seed": recipe.seed,
        "num_boost_round": recipe.rounds,
        "scale_pos_weight": (len(y) - positives) / positives
        if recipe.variant == "weighted"
        else 1.0,
        "spec_version": spec_version,
        "fx_version": fx_version,
        "dataset": ds,
        "features_tx_snapshot_id": snapshot,
        "train_rows": len(y),
        "train_positives": positives,
    }
    tags = build_tags(build_doc)
    out = m07 / "retrain" / build_id
    out.mkdir(parents=True, exist_ok=True)

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5001"))
    mlflow.set_experiment(f"aml-{ds}")
    client = MlflowClient()
    with mlflow.start_run(run_name=f"retrain-{build_id}") as active:
        run_id = active.info.run_id
        mlflow.log_params(params)
        mlflow.log_metrics({"val_pr_auc": val_pr_auc, "val_roc_auc": val_roc_auc})
        mlflow.set_tags(tags)
        info = mlflow.xgboost.log_model(
            booster, name="model", registered_model_name=registry.MODEL_NAME
        )
        version = str(info.registered_model_version)
        baseline["model_version"] = version  # known before the artifact is attached (D49)
        common.write_json(out / "baseline_dist.json", baseline)
        mlflow.log_artifact(str(out / "baseline_dist.json"), artifact_path="drift")
    for key, value in {**tags, "baseline_dist": f"runs:/{run_id}/drift/baseline_dist.json"}.items():
        client.set_model_version_tag(registry.MODEL_NAME, version, key, value)
    client.set_registered_model_alias(registry.MODEL_NAME, registry.CHALLENGER_ALIAS, version)

    common.write_json(
        out / "train.json",
        {
            **prov,
            "dataset": ds,
            "config": {**params, "build_id": build_id, "as_of": build_doc["config"]["as_of"]},
            "data": {
                "train_rows": len(y),
                "train_positives": positives,
                "features_tx_snapshot_id": snapshot,
                "val_rows": len(y_val),
                "val_positives": int(y_val.sum()),
            },
            "build": {
                k: build_doc[k]
                for k in (
                    "build_id",
                    "git_sha",
                    "by_source",
                    "content_sha256",
                    "test_period_ground_truth_rows",
                )  # fmt: skip
            },
            "features_record": f"results/M02/{ds}/features.json",
            "selection": {
                "variant": recipe.variant,
                "rule": "the champion's variant and seed, best_iteration + 1 rounds, no early "
                "stopping; nothing is selected on the gate set",
                "champion": {
                    "variant": recipe.variant,
                    "seed": recipe.seed,
                    "best_iteration": best,
                    "val_pr_auc": val_pr_auc,
                    "val_roc_auc": val_roc_auc,
                },
                "model_version": version,
                "mlflow_run_id": run_id,
            },
            "test_access_log_lines": [] if access is None else access.lines,
            "seconds_total": round(time.perf_counter() - started, 1),
        },
    )
    return out


def _iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, UTC).date().isoformat()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--build-id", required=True)
    p.add_argument("--test-access", action="store_true")
    args = p.parse_args(argv)
    out = run(args.ds, args.build_id, test_access=args.test_access)
    doc = json.loads((out / "train.json").read_text())
    print(json.dumps({"run_dir": str(out), "model_version": doc["selection"]["model_version"]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
