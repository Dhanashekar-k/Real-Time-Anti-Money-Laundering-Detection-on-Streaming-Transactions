"""The HI-Medium champion recipe, as a SageMaker training job entry point (M12, D90).

Runs INSIDE the container, started by `ops/sagemaker_job.py` (the code arrives as the `code`
channel, the data as the `train` and `val` channels). It is the recipe of `ml/train.py` for one fit:
variant `unweighted`, seed 3, `tree_method=hist`, early stopping 50 rounds on validation `aucpr`,
at most 1000 rounds, an iterator-fed `QuantileDMatrix` with 500,000-row batches in `tx_id` order
(D47). The parts of each channel are multiples of 500,000 rows (the exporter checks), so the batch
boundaries are the ones the local fit had.

Writes to /opt/ml/model: `aml-xgb.ubj` (the booster) and `report.json` (the run's facts).
The test split is never an input: only `train` and `val` channels exist.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

import numpy as np
import pyarrow.parquet as pq
import xgboost as xgb

BATCH_ROWS = 500_000
CHANNELS = Path(os.environ.get("SM_INPUT_DIR", "/opt/ml/input")) / "data"
MODEL_DIR = Path(os.environ.get("SM_MODEL_DIR", "/opt/ml/model"))
HYPERPARAMETERS = Path(os.environ.get("SM_HP_FILE", "/opt/ml/input/config/hyperparameters.json"))
# the recipe of ml/train.py BASE_PARAMS; `seed` and `nthread` come from the hyperparameters
BASE_PARAMS: dict[str, Any] = {
    "objective": "binary:logistic",
    "eval_metric": "aucpr",
    "tree_method": "hist",
    "max_depth": 6,
    "eta": 0.1,
    "subsample": 0.8,
    "colsample_bytree": 0.8,
    "min_child_weight": 1,
}
LABEL = "y"
ID = "tx_id"


def part_files(channel: str) -> list[Path]:
    files = sorted((CHANNELS / channel).glob("part-*.parquet"))
    if not files:
        raise FileNotFoundError(f"no part-*.parquet in channel {channel!r}")
    return files


def feature_names(path: Path) -> list[str]:
    return [n for n in pq.ParquetFile(path).schema_arrow.names if n not in (ID, LABEL)]


def read_part(path: Path, names: list[str]) -> tuple[np.ndarray, np.ndarray]:
    """(float32 features with NaN for null, int labels) of one part file."""
    table = pq.read_table(path, columns=[*names, LABEL])
    x = np.empty((table.num_rows, len(names)), dtype=np.float32)
    for j, name in enumerate(names):
        x[:, j] = table.column(name).to_numpy(zero_copy_only=False)
    return x, table.column(LABEL).to_numpy(zero_copy_only=False).astype(np.float32)


class PartIter(xgb.DataIter):
    """Feeds the parts in file order, `BATCH_ROWS` rows at a time.

    XGBoost makes two passes over an iterator (sketch, then build), so `reset` starts over at the
    first row and the order never changes. A part holds a whole number of batches (the exporter
    guarantees it, except the last), so a batch never straddles two files and the boundaries equal
    the local fit's (rows 0-499,999, 500,000-999,999, ...)."""

    def __init__(self, files: list[Path], names: list[str]) -> None:
        super().__init__()
        self._files, self._names = files, names
        self._file = 0
        self._x: np.ndarray | None = None
        self._y: np.ndarray | None = None
        self._at = 0
        self.rows_served = 0

    def next(self, input_data: Any) -> bool:
        while self._x is None or self._at >= len(self._x):
            if self._file >= len(self._files):
                return False
            self._x, self._y = read_part(self._files[self._file], self._names)
            self._file += 1
            self._at = 0
        stop = min(len(self._x), self._at + BATCH_ROWS)
        assert self._y is not None
        input_data(data=self._x[self._at : stop], label=self._y[self._at : stop],
                   feature_names=self._names)  # fmt: skip
        self._at = stop
        return True

    def reset(self) -> None:
        self._file, self._x, self._y, self._at = 0, None, None, 0


def labels(files: list[Path]) -> np.ndarray:
    return np.concatenate(
        [pq.read_table(f, columns=[LABEL]).column(LABEL).to_numpy().astype(np.int8) for f in files]
    )


def main() -> int:
    from sklearn.metrics import average_precision_score, roc_auc_score

    hp = {k: v for k, v in json.loads(HYPERPARAMETERS.read_text()).items()}
    seed = int(hp.get("seed", 3))
    nthread = int(hp.get("nthread", 12))
    max_rounds = int(hp.get("max_rounds", 1000))
    early = int(hp.get("early_stopping_rounds", 50))
    train_files, val_files = part_files("train"), part_files("val")
    names = feature_names(train_files[0])
    if feature_names(val_files[0]) != names:
        raise RuntimeError("train and val parts have different feature columns")
    print(f"xgboost {xgb.__version__}; {len(names)} features; nthread {nthread}; seed {seed}")

    started = time.perf_counter()
    dtrain = xgb.QuantileDMatrix(PartIter(train_files, names), nthread=nthread)
    dval = xgb.QuantileDMatrix(PartIter(val_files, names), ref=dtrain, nthread=nthread)
    sketch_s = time.perf_counter() - started
    print(
        f"matrices built: {dtrain.num_row()} train rows, {dval.num_row()} val rows, "
        f"{sketch_s:.0f} s"
    )

    params = {**BASE_PARAMS, "seed": seed, "nthread": nthread}
    t0 = time.perf_counter()
    booster = xgb.train(
        params, dtrain, num_boost_round=max_rounds, evals=[(dval, "val")],
        early_stopping_rounds=early, verbose_eval=50,
    )  # fmt: skip
    fit_s = time.perf_counter() - t0
    best = int(booster.best_iteration)
    scores = booster.predict(dval, iteration_range=(0, best + 1))
    y_val = labels(val_files)
    report = {
        "xgboost": xgb.__version__,
        "params": params,
        "variant": "unweighted",
        "seed": seed,
        "nthread": nthread,
        "max_rounds": max_rounds,
        "early_stopping_rounds": early,
        "best_iteration": best,
        "rounds_trained": int(booster.num_boosted_rounds()),
        "train_rows": int(dtrain.num_row()),
        "val_rows": int(dval.num_row()),
        "train_positives": int(labels(train_files).sum()),
        "val_positives": int(y_val.sum()),
        "val_pr_auc": float(average_precision_score(y_val, scores)),
        "val_roc_auc": float(roc_auc_score(y_val, scores)),
        "matrix_build_seconds": round(sketch_s, 1),
        "fit_seconds": round(fit_s, 1),
        "features": names,
    }
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    booster.save_model(MODEL_DIR / "aml-xgb.ubj")
    (MODEL_DIR / "report.json").write_text(json.dumps(report, indent=2))
    print(json.dumps({k: v for k, v in report.items() if k != "features"}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
