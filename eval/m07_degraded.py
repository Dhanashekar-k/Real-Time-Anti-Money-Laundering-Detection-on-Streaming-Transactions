"""A deliberately degraded challenger, for the gate's rejection path (M07, D72).

    uv run python -m eval.m07_degraded            (then: ml.promote on the directory it prints)

The champion's recipe (variant, rounds, and gate rule 2's five seeds) on a hash-chosen 1% of the
champion's own training rows. The choice reads `tx_id` only, and the share was fixed before the
gate ran. It registers a model version tagged as deliberately degraded, moves no alias
(`challenger` stays on the latest real retrain) and writes
`results/M07/<ds>/rejection/<id>/train.json` in the shape the gate reads.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import numpy as np

from batch.spark import common
from features.spec import load_spec
from ml import data, registry, retrain, train

KEEP_FRACTION = 0.01
SALT = "m07-degraded-v1"


def keep(tx_ids: np.ndarray, fraction: float) -> np.ndarray:
    """True for the share of ids whose salted SHA-256 falls below `fraction`."""
    limit = int(fraction * 2**64)
    return np.array(
        [
            int.from_bytes(hashlib.sha256(f"{SALT}:{i}".encode()).digest()[:8], "big") < limit
            for i in tx_ids.tolist()
        ],
        dtype=bool,
    )


def run(ds: str) -> Path:
    import mlflow
    import mlflow.xgboost
    from mlflow import MlflowClient

    prov = common.provenance()
    if prov["git_dirty"]:
        raise RuntimeError("uncommitted code changes: commit first")
    champion_doc = json.loads((common.ROOT / "results" / "M02" / ds / "train.json").read_text())
    features_doc = json.loads((common.ROOT / "results" / "M02" / ds / "features.json").read_text())
    recipe = retrain.recipe_from(champion_doc)
    spec_version, fx_version = retrain.versions_for_run(load_spec(), features_doc)
    snapshot = train._table_snapshot(ds, "features_tx")
    retrain.check_features_unchanged(champion_doc, snapshot)

    names = data.feature_names()
    matrix = data.read_matrix(ds, "train", burn_in=True)
    tx_ids, y_all = matrix.meta["tx_id"].to_numpy(), matrix.meta["y"].to_numpy()
    if len(y_all) != champion_doc["data"]["train_rows"]:
        raise RuntimeError("these are not the champion's training rows")
    mask = keep(tx_ids, KEEP_FRACTION)
    x, y = np.asarray(matrix.x)[mask], y_all[mask]
    matrix.close()
    members = retrain.fit_gate_seeds(x, y, names, recipe)
    booster = members[recipe.seed]

    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    run_name = f"degraded_{stamp}_{prov['git_sha'][:7]}"
    digest = hashlib.sha256(b"degraded")
    digest.update(tx_ids[mask].astype("<i8").tobytes())
    digest.update(y.astype("<i1").tobytes())
    degradation = f"{KEEP_FRACTION:.0%} of the champion's training rows, chosen by hash of tx_id"
    build = {
        "build_id": run_name,
        "content_sha256": digest.hexdigest(),
        "git_sha": prov["git_sha"],
        "degradation": degradation,
        "rows": int(mask.sum()),
        "positives": int(y.sum()),
        "of_rows": len(y_all),
        "of_positives": int(y_all.sum()),
        "test_period_ground_truth_rows": 0,
    }
    tags = {
        "build_id": run_name,
        "content_sha256": build["content_sha256"],
        "deliberately_degraded": degradation,
    }
    params = {
        **train.BASE_PARAMS,
        "variant": recipe.variant,
        "seed": recipe.seed,
        "num_boost_round": recipe.rounds,
        "spec_version": spec_version,
        "fx_version": fx_version,
        "dataset": ds,
        "features_tx_snapshot_id": snapshot,
        "train_rows": int(mask.sum()),
        "train_positives": int(y.sum()),
    }
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5001"))
    mlflow.set_experiment(f"aml-{ds}")
    client = MlflowClient()
    with mlflow.start_run(run_name=run_name) as active:
        mlflow.log_params(params)
        mlflow.set_tags(tags)
        info = mlflow.xgboost.log_model(
            booster, name="model", registered_model_name=registry.MODEL_NAME
        )
        with tempfile.TemporaryDirectory() as tmp:
            member_record = retrain.save_gate_members(members, recipe.seed, Path(tmp))
            mlflow.log_artifacts(tmp, artifact_path="gate_seeds")
    version = str(info.registered_model_version)
    for key, value in tags.items():
        client.set_model_version_tag(registry.MODEL_NAME, version, key, value)

    out = common.ROOT / "results" / "M07" / ds / "rejection" / run_name
    common.write_json(
        out / "train.json",
        {
            **prov,
            "dataset": ds,
            "config": {**params, "keep_fraction": KEEP_FRACTION, "salt": SALT},
            "build": build,
            "gate_seeds": member_record,
            "selection": {"model_version": version, "mlflow_run_id": active.info.run_id},
        },
    )
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    out = run(p.parse_args(argv).ds)
    print(json.dumps({"run_dir": str(out)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
