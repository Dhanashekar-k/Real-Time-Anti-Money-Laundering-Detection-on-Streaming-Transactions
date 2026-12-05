"""M12 step 4: does the SageMaker-trained model equal the local HI-Medium champion? (D90)

    uv run python -m eval.m12_match      # needs `make up` (MLflow), the SSD and var/m12/model/

Both models score the 6,380,410 HI-Medium VALIDATION rows locally. Pass = validation PR-AUC and F1
(per-bank thresholds frozen from `results/M02/hi_medium/thresholds.json`) are equal to 4 decimals.
The maximum absolute score difference is reported either way. No HI-Medium test row is read, and a
FAIL stops the milestone (no HI-Large row is scored). The result goes to
`results/M12/hi_large/match_check.json`.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
DS = "hi_medium"
MODEL_DIR = ROOT / "var" / "m12" / "model"
OUT = ROOT / "results" / "M12" / "hi_large" / "match_check.json"
DECIMALS = 4


def f1_at(
    y: np.ndarray, score: np.ndarray, bank: np.ndarray, thresholds: Mapping[str, float]
) -> dict[str, float]:
    """Precision, recall and F1 of 'alert when score >= the row's bank threshold'."""
    thr = np.array([thresholds[b] for b in bank], dtype=np.float64)
    alert = score.astype(np.float64) >= thr
    tp = int(np.sum(alert & (y == 1)))
    fp = int(np.sum(alert & (y == 0)))
    fn = int(np.sum(~alert & (y == 1)))
    p = tp / (tp + fp) if tp + fp else 0.0
    r = tp / (tp + fn) if tp + fn else 0.0
    return {
        "alerts": tp + fp, "tp": tp, "fp": fp, "fn": fn, "precision": p, "recall": r,
        "f1": 2 * p * r / (p + r) if p + r else 0.0,
    }  # fmt: skip


def compare(
    y: np.ndarray,
    bank: np.ndarray,
    local: np.ndarray,
    sagemaker: np.ndarray,
    thresholds: Mapping[str, float],
) -> dict[str, Any]:
    from sklearn.metrics import average_precision_score

    out: dict[str, Any] = {}
    for name, s in (("local_champion", local), ("sagemaker", sagemaker)):
        out[name] = {
            "pr_auc": float(average_precision_score(y, s)),
            **f1_at(y, s, bank, thresholds),
        }
    diff = np.abs(local.astype(np.float64) - sagemaker.astype(np.float64))
    pr_a, pr_b = out["local_champion"]["pr_auc"], out["sagemaker"]["pr_auc"]
    f_a, f_b = out["local_champion"]["f1"], out["sagemaker"]["f1"]
    out["max_abs_score_diff"] = float(diff.max())
    out["rows_with_any_difference"] = int((diff > 0).sum())
    out["pr_auc_equal_to_4_decimals"] = round(pr_a, DECIMALS) == round(pr_b, DECIMALS)
    out["f1_equal_to_4_decimals"] = round(f_a, DECIMALS) == round(f_b, DECIMALS)
    out["passed"] = bool(out["pr_auc_equal_to_4_decimals"] and out["f1_equal_to_4_decimals"])
    return out


def frozen_thresholds() -> dict[str, float]:
    doc = json.loads((ROOT / "results" / "M02" / DS / "thresholds.json").read_text())
    return {b: float(v["f1_optimal"]["threshold"]) for b, v in doc["banks"].items()}


def main(argv: Sequence[str] | None = None) -> int:
    import mlflow
    import xgboost as xgb

    from batch.spark import common
    from ml import data, registry

    common.require_data_root()
    report = json.loads((MODEL_DIR / "report.json").read_text())
    names = data.feature_names()
    if report["features"] != names:
        raise SystemExit("the SageMaker model's feature list differs from the repository's")
    mlflow.set_tracking_uri("http://localhost:5001")
    local = mlflow.xgboost.load_model(
        f"models:/{registry.MODEL_NAME}@{registry.champion_alias(DS)}"
    )
    sm = xgb.Booster()
    sm.load_model(MODEL_DIR / "aml-xgb.ubj")
    val = data.read_matrix(
        DS, "val"
    )  # validation only: `read_matrix` refuses test without the gate
    try:
        dval = xgb.DMatrix(val.x, feature_names=names)
        s_local = local.predict(dval, iteration_range=(0, int(local.best_iteration) + 1))
        s_sm = sm.predict(dval, iteration_range=(0, int(report["best_iteration"]) + 1))
        y = val.meta["y"].to_numpy()
        bank = val.meta["bank"].to_numpy()
    finally:
        val.close()
    result = compare(y, bank, s_local, s_sm, frozen_thresholds())
    train = json.loads((ROOT / "results" / "M02" / DS / "train.json").read_text())
    doc = {
        "check": "SageMaker model vs the local HI-Medium champion on the validation rows (D90)",
        "dataset": DS,
        "split": "val",
        "rows": int(len(y)),
        "positives": int(y.sum()),
        "local_best_iteration": int(local.best_iteration),
        "sagemaker_best_iteration": int(report["best_iteration"]),
        "train_json_val_pr_auc": train["selection"]["champion"]["val_pr_auc"],
        "thresholds_frozen_from": "results/M02/hi_medium/thresholds.json (per-bank F1-optimal)",
        "criterion": f"validation PR-AUC and F1 equal to {DECIMALS} decimals",
        **result,
        **common.provenance(),
    }
    OUT.parent.mkdir(parents=True, exist_ok=True)
    common.write_json(OUT, doc)
    verdict = "PASS" if result["passed"] else "FAIL"
    print(f"{verdict}: PR-AUC {result['local_champion']['pr_auc']:.6f} vs "
          f"{result['sagemaker']['pr_auc']:.6f}; F1 {result['local_champion']['f1']:.6f} vs "
          f"{result['sagemaker']['f1']:.6f}; max |score diff| {result['max_abs_score_diff']:.3g}")  # fmt: skip  # noqa: E501
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
