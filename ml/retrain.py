"""Train a challenger on a stored training set (M07 §3, step 4).

    uv run python -m ml.retrain --ds hi_small --build-id <id> [--test-access]

The recipe is the champion's, fixed: the variant and seed of `results/M02/<ds>/train.json` and
`best_iteration + 1` boosting rounds. There is no validation set and no early stopping, so the
challenger never sees the promotion gate's set (D71). With no new rows the champion's seed
reproduces the champion's trees, which is the control for the whole loop: a unit test shows it on
synthetic data, `results/M07/hi_small/stop_a.json` on HI-Small.

Gate rule 2 (D73) judges the mean over five seeds, so this trains five models that differ in their
seed only. The champion's seed is the model registered as a version. The other four are stored as
files on that version's MLflow run, with their sha256 in `train.json`; they are evaluation only.

This is NOT `ml.train.run`: it moves no champion alias and writes nothing under results/M02/. It
registers a model version, points `challenger` at it and writes
`results/M07/<ds>/retrain/<build_id>/{train,baseline_dist}.json`. `ml.promote` decides what happens
next.

It refuses to run on a dirty tree (a version trained from uncommitted code can never be attested),
and if `features_tx` is not the snapshot the champion was trained on, or was built with other spec
or FX versions than the code has now (those versions are what the challenger records, and what gate
check 3 compares with the serving model's). A build whose ground truth reaches the test period holds
test-period labels: `load_build`, the only reader of a stored build, then requires
`--test-access` and logs the read through `eval.holdout_gate` before any label is read.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import tempfile
import time
from collections.abc import Mapping
from dataclasses import dataclass, replace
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
from features.spec import load_spec
from ml import data, drift_baseline, metrics, promote, registry, thresholds, train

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


def fit_gate_seeds(
    x: Any,
    y: np.ndarray,
    names: list[str],
    recipe: Recipe,
    batch_rows: int = train.ITER_BATCH_ROWS,
) -> dict[int, xgb.Booster]:
    """The five challengers of gate rule 2 (D73), in seed order: only the seed differs."""
    return {
        seed: fit_challenger(x, y, names, replace(recipe, seed=seed), batch_rows)
        for seed in promote.gate_seeds(recipe.seed)
    }


def save_gate_members(
    members: Mapping[int, xgb.Booster], registered_seed: int, folder: Path
) -> dict[str, Any]:
    """Write every member but the registered one into `folder`; returns train.json's record."""
    out = []
    for seed, booster in members.items():
        if seed == registered_seed:
            out.append({"seed": seed, "artifact": None})
            continue
        path = folder / f"seed_{seed}.ubj"
        booster.save_model(path)
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        out.append({"seed": seed, "artifact": f"gate_seeds/{path.name}", "sha256": digest})
    return {"registered_seed": registered_seed, "members": out}


# --- checks on the inputs -------------------------------------------------------------------------


def check_build(
    rows: pd.DataFrame,
    build_doc: Mapping[str, Any],
    *,
    gate_lo_ms: int,
    gate_hi_ms: int,
    burn_in_end_ms: int,
) -> None:
    """The stored rows are the ones the builder recorded, and none may not be trained on."""
    if len(rows) != build_doc["rows"]:
        raise RuntimeError(f"the table holds {len(rows)} rows, the build made {build_doc['rows']}")
    if bts.content_hash(rows) != build_doc["content_sha256"]:
        raise RuntimeError("the table's content differs from the hash the builder recorded")
    ts = rows["event_ts_ms"]
    in_gate = int(((ts >= gate_lo_ms) & (ts < gate_hi_ms)).sum())
    if in_gate:
        raise RuntimeError(f"the build holds {in_gate} rows of the promotion gate window")
    early = int((ts < burn_in_end_ms).sum())
    if early:
        raise RuntimeError(f"the build holds {early} rows of the burn-in")


def check_features_unchanged(champion_doc: Mapping[str, Any], snapshot_now: int | None) -> None:
    trained_on = champion_doc["data"]["features_tx_snapshot_id"]
    if snapshot_now != trained_on:
        raise RuntimeError(
            f"features_tx is at snapshot {snapshot_now}; the champion was trained on {trained_on}. "
            "A challenger on other features cannot be compared with it."
        )


def versions_for_run(spec: Any, features_doc: Mapping[str, Any]) -> tuple[int, int]:
    """(spec_version, fx_version) of a challenger: the code's, and the feature table must match."""
    code = (int(spec.spec_version), int(spec.fx_version_required))
    built = features_doc["config"]
    table = (int(built["spec_version"]), int(built["fx_version_required"]))
    if table != code:
        raise RuntimeError(
            f"features_tx was built with (spec, fx) = {table}, the code is at {code}: rebuild the "
            "features before retraining"
        )
    return code


def build_tags(build_doc: Mapping[str, Any]) -> dict[str, str]:
    """The MLflow tags of a retrained version: where its labels came from."""
    tags = {
        "build_id": build_doc["build_id"],
        "content_sha256": build_doc["content_sha256"],  # same rows = same model (one verdict)
        "as_of": build_doc["config"]["as_of"],
        "label_delay_days": str(build_doc["config"]["label_delay_days"]),
        "test_period_ground_truth_rows": str(build_doc["test_period_ground_truth_rows"]),
    }
    for source in (bts.GROUND_TRUTH, bts.ANALYST):
        block = build_doc["by_source"].get(source, {})
        tags[f"rows_{source}"] = str(block.get("rows", 0))
        tags[f"positives_{source}"] = str(block.get("positives", 0))
    return tags


def _scan_build(ds: str, build_id: str, columns: Any) -> pd.DataFrame:
    """Some columns of one stored build, through the Iceberg catalog (a snapshot per build)."""
    from pyiceberg.catalog.sql import SqlCatalog
    from pyiceberg.expressions import EqualTo

    catalog = SqlCatalog("lake", uri=common.pyiceberg_uri(), warehouse=f"file://{common.WAREHOUSE}")
    table = catalog.load_table(bts.table_name(ds).removeprefix("lake."))
    arrow = table.scan(
        row_filter=EqualTo("build_id", build_id), selected_fields=tuple(columns)
    ).to_arrow()
    return arrow.to_pandas()[list(columns)]


def _test_start_ms(ds: str) -> int:
    doc = json.loads((common.ROOT / "results" / "M01" / ds / "split.json").read_text())
    return int(doc["t2_ms"])


def load_build(ds: str, build_id: str, *, access: Any = None) -> pd.DataFrame:
    """One stored build in tx_id order. The only reader of stored labels.

    It first reads when each row is from and where its label came from, no label. If any
    ground-truth row is a test-period row, it requires `access` and logs the read, then reads the
    labels. It looks at the stored rows themselves, not at what a results file says about them.
    (Rows labelled by an analyst are not ground truth.)
    """
    keys = _scan_build(ds, build_id, ("event_ts_ms", "label_source"))
    is_truth = keys["label_source"].astype(str) == bts.GROUND_TRUTH
    test_rows = int((is_truth & (keys["event_ts_ms"] >= _test_start_ms(ds))).sum())
    if test_rows:
        holdout_gate.record_derived_read(
            access, ds=ds, what=f"build {build_id}", test_rows=test_rows
        )
    frame = _scan_build(ds, build_id, bts.COLUMNS)
    frame = frame.assign(label_source=frame["label_source"].astype(str))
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
    features_doc = json.loads((common.ROOT / "results" / "M02" / ds / "features.json").read_text())
    spec_version, fx_version = versions_for_run(load_spec(), features_doc)
    snapshot = train._table_snapshot(ds, "features_tx")
    check_features_unchanged(champion_doc, snapshot)

    access = None
    if test_access:
        access = holdout_gate.open_access(
            READER, ds, f"M07 retrain on training set {build_id}", final=True
        )
    rows = load_build(ds, build_id, access=access)  # logs first if it holds test-period truth
    split_doc = json.loads((common.ROOT / "results" / "M01" / ds / "split.json").read_text())
    check_build(
        rows, build_doc,
        gate_lo_ms=int(split_doc["t1_ms"]), gate_hi_ms=int(split_doc["t2_ms"]),
        burn_in_end_ms=int(champion_doc["config"]["burn_in_end_ms"]),
    )  # fmt: skip

    names = data.feature_names()
    spill = common.DATA_ROOT / "tmp" / f"retrain_{ds}"
    shutil.rmtree(spill, ignore_errors=True)
    try:
        matrix = data.read_examples_matrix(ds, rows, spill_to=spill / "train.npy")
        y = matrix.meta["y"].to_numpy()
        feature_part = drift_baseline.feature_distributions(matrix.x, names)
        members = fit_gate_seeds(matrix.x, y, names, recipe)
        booster = members[recipe.seed]  # the one that is registered and would serve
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
        with tempfile.TemporaryDirectory() as tmp:
            member_record = save_gate_members(members, recipe.seed, Path(tmp))
            mlflow.log_artifacts(tmp, artifact_path="gate_seeds")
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
            "gate_seeds": member_record,
            "selection": {
                "variant": recipe.variant,
                "rule": "the champion's variant and seed, best_iteration + 1 rounds, no early "
                "stopping; nothing is selected on the gate set",
                "model": {  # the challenger's own record (not the champion's)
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
