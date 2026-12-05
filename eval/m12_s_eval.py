"""M12 (D93): the SageMaker-trained model S on HI-Medium: its own thresholds, one test read.

    uv run python -m eval.m12_s_eval thresholds   # validation rows only; writes thresholds.json
    uv run python -m eval.m12_s_eval final        # reads the test split ONCE, through the gate

`thresholds` chooses S's per-bank F1-optimal and budget thresholds on S's own HI-Medium validation
scores with the same procedure as the champion's (`ml.thresholds.per_bank`, 200 alerts per day),
and writes them before any test row is touched. `final` loads them back and calls
`eval.model_eval.run_external`, the only code that may read the test split (`--final` semantics,
clean tree, one line in `results/M12/hi_medium/sagemaker_model/test_access_log.txt`). A refusal by
the gate is an error that stops the milestone. Needs the SSD and `var/m12/model/` (not MLflow).
"""

from __future__ import annotations

import argparse
import hashlib
import json
from collections.abc import Sequence
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DS = "hi_medium"
MODEL_DIR = ROOT / "var" / "m12" / "model"
OUT = ROOT / "results" / "M12" / DS / "sagemaker_model"
K_ALERTS_PER_DAY = 200
LABEL = "SageMaker-trained HI-Medium model S (aml-xgb recipe, seed 3, job in sagemaker_train.json)"


def load_s() -> tuple[object, int, str]:
    import xgboost as xgb

    report = json.loads((MODEL_DIR / "report.json").read_text())
    booster = xgb.Booster()
    booster.load_model(MODEL_DIR / "aml-xgb.ubj")
    sha = hashlib.sha256((MODEL_DIR / "aml-xgb.ubj").read_bytes()).hexdigest()
    return booster, int(report["best_iteration"]), sha


def thresholds_step() -> int:
    import pandas as pd
    import xgboost as xgb

    from batch.spark import common
    from ml import data, thresholds

    common.require_data_root()
    booster, best, sha = load_s()
    names = data.feature_names()
    val = data.read_matrix(DS, "val")  # refuses the test split without the gate
    try:
        score = booster.predict(  # type: ignore[attr-defined]
            xgb.DMatrix(val.x, feature_names=names), iteration_range=(0, best + 1)
        )
        frame = pd.DataFrame(
            {
                "bank": val.meta["bank"].to_numpy(),
                "y": val.meta["y"].to_numpy(),
                "score": score,
                "ts": val.meta["event_ts_ms"].to_numpy(),
            }
        )
    finally:
        val.close()
    per_bank = thresholds.per_bank(frame, K_ALERTS_PER_DAY)
    OUT.mkdir(parents=True, exist_ok=True)
    common.write_json(
        OUT / "thresholds.json",
        {
            "dataset": DS,
            "model": LABEL,
            "model_sha256": sha,
            "best_iteration": best,
            "tuned_on": "val (HI-Medium validation rows, this model's own scores)",
            "k_alerts_per_day": K_ALERTS_PER_DAY,
            "val_rows": int(len(frame)),
            "banks": per_bank,
            **common.provenance(),
        },
    )
    for bank, cfg in per_bank.items():
        print(f"bank {bank}: F1-optimal threshold {cfg['f1_optimal']['threshold']:.6f}")
    return 0


def final_step() -> int:
    from batch.spark import common
    from eval import model_eval

    common.require_data_root()
    booster, best, sha = load_s()
    doc = json.loads((OUT / "thresholds.json").read_text())
    if doc["model_sha256"] != sha:
        raise SystemExit("thresholds.json belongs to a different model file")
    model_eval.run_external(
        DS,
        final=True,
        booster=booster,
        best_iteration=best,
        thresholds_doc=doc["banks"],
        out_dir=OUT,
        label=LABEL,
        rules_dir=ROOT / "results" / "M02" / DS,
    )
    print(f"-> {OUT}/metrics.json, matched_recall.json")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("step", choices=["thresholds", "final"])
    args = parser.parse_args(argv)
    return thresholds_step() if args.step == "thresholds" else final_step()


if __name__ == "__main__":
    raise SystemExit(main())
