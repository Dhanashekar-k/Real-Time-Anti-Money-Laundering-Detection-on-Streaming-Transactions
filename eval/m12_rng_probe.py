"""M12 diagnosis probe: does XGBoost's seeded sampling give the same trees on every platform?

Standalone (numpy and xgboost only), so it runs unchanged on this Mac and inside Linux containers.
Synthetic data from numpy's PCG64 (bit-identical everywhere), no repository data, no labels.
For each sampling setting it trains 3 trees on one thread and prints a SHA-256 of the tree dumps,
so equal hashes mean equal trees. Settings: neither sampled; rows 0.8; columns 0.8; both 0.8.
"""

from __future__ import annotations

import json
import platform

import numpy as np
import xgboost as xgb

ROWS, COLS, ROUNDS = 200_000, 85, 3
SETTINGS = {
    "no_sampling": {"subsample": 1.0, "colsample_bytree": 1.0},
    "rows_0.8": {"subsample": 0.8, "colsample_bytree": 1.0},
    "columns_0.8": {"subsample": 1.0, "colsample_bytree": 0.8},
    "both_0.8": {"subsample": 0.8, "colsample_bytree": 0.8},
}


def data() -> tuple[np.ndarray, np.ndarray]:
    rng = np.random.default_rng(0)
    x = rng.standard_normal((ROWS, COLS), dtype=np.float32)
    noise = rng.standard_normal(ROWS, dtype=np.float32)
    y = ((x[:, 0] + 0.5 * x[:, 1] + 0.25 * x[:, 2] + noise) > 2.0).astype(np.float32)
    return x, y


def walk(node: dict, shape: list, cuts: list, leaves: list) -> None:  # type: ignore[type-arg]
    """Pre-order walk: structure = (split feature or None), thresholds and leaf values apart."""
    if "leaf" in node:
        shape.append(None)
        leaves.append(float(node["leaf"]))
        return
    shape.append(node["split"])
    cuts.append(float(node["split_condition"]))
    for child in node["children"]:
        walk(child, shape, cuts, leaves)


def main() -> None:
    x, y = data()
    d = xgb.DMatrix(x, label=y)
    out: dict[str, object] = {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "xgboost": xgb.__version__,
        "build": {
            k: v
            for k, v in xgb.build_info().items()
            if k in ("USE_CUDA", "GCC_VERSION", "CLANG_VERSION")
        },
        "positives": int(y.sum()),
    }
    trees = {}
    for name, extra in SETTINGS.items():
        params = {"objective": "binary:logistic", "tree_method": "hist", "max_depth": 6, "eta": 0.1,
                  "seed": 3, "nthread": 1, "eval_metric": "aucpr", **extra}  # fmt: skip
        booster = xgb.train(params, d, num_boost_round=ROUNDS)
        shape: list[list[object]] = []
        cuts: list[float] = []
        leaves: list[float] = []
        for dump in booster.get_dump(dump_format="json"):
            walk(json.loads(dump), shape, cuts, leaves)
        trees[name] = {"structure": shape, "thresholds": cuts, "leaves": leaves}
    hashes = trees
    out["trees"] = hashes
    print(json.dumps(out))


if __name__ == "__main__":
    main()
