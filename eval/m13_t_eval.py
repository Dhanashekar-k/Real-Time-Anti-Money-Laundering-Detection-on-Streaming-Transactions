"""M13 (D95, D96): the tuned model T on HI-Medium: its own thresholds, one test read.

    uv run python -m eval.m13_t_eval thresholds   # validation rows only; writes thresholds.json
    uv run python -m eval.m13_t_eval final        # reads the test split ONCE, through the gate
    uv run python -m eval.m13_t_eval export       # model_T/ (file + report) for the scoring job

T = the median-validation-PR-AUC seed of the five confirmation fits of the best trial (D95): seed 4
in `results/M13/hi_medium/confirm.json`, file `var/m13/models/tuned-seed4.ubj`. `thresholds`
chooses T's per-bank F1-optimal and budget thresholds on T's own HI-Medium validation scores with
the procedure of the champion and of S (`ml.thresholds.per_bank`, 200 alerts per day), and checks
the saved file against the validation PR-AUC the confirmation recorded. `final` loads the thresholds
back and calls `eval.model_eval.run_external`, the only code that may read the test split (clean
tree, one line in `results/M13/hi_medium/tuned_model/test_access_log.txt`). A refusal by the gate
stops the milestone. Needs the SSD; not MLflow, T is not registered.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from collections.abc import Sequence
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DS = "hi_medium"
CONFIRM = ROOT / "results" / "M13" / DS / "confirm.json"
OUT = ROOT / "results" / "M13" / DS / "tuned_model"
MODEL_FILE_DIR = ROOT / "var" / "m13" / "models"
MODEL_DIR_T = ROOT / "var" / "m13" / "model_T"  # the scoring job's copy: file + report.json
K_ALERTS_PER_DAY = 200
LABEL = "M13 tuned HI-Medium model T (best trial 24 settings, seed 4 = the median seed, D95)"


def chosen_seed() -> dict[str, object]:
    """The seed D95 names, from the confirmation record: the median validation PR-AUC one."""
    doc = json.loads(CONFIRM.read_text())
    seed = int(doc["median_seed_would_be_T"])
    row = next(s for s in doc["seeds"] if s["seed"] == seed)
    return {"seed": seed, "best_iteration": int(row["best_iteration"]),
            "val_pr_auc": float(row["val_pr_auc"]), "trial": int(doc["best_trial"])}  # fmt: skip


def load_t() -> tuple[object, int, str, Path]:
    import xgboost as xgb

    info = chosen_seed()
    path = MODEL_FILE_DIR / f"tuned-seed{info['seed']}.ubj"
    booster = xgb.Booster()
    booster.load_model(path)
    sha = hashlib.sha256(path.read_bytes()).hexdigest()
    return booster, int(info["best_iteration"]), sha, path  # type: ignore[arg-type]


def thresholds_step() -> int:
    import pandas as pd
    import xgboost as xgb
    from sklearn.metrics import average_precision_score

    from batch.spark import common
    from ml import data, thresholds

    common.require_data_root()
    booster, best, sha, _ = load_t()
    info = chosen_seed()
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
    pr = float(average_precision_score(frame["y"], frame["score"]))
    recorded = float(info["val_pr_auc"])  # type: ignore[arg-type]
    if abs(pr - recorded) > 1e-6:
        raise SystemExit(f"the saved file scores {pr} on validation, confirm.json says {recorded}")
    per_bank = thresholds.per_bank(frame, K_ALERTS_PER_DAY)
    OUT.mkdir(parents=True, exist_ok=True)
    common.write_json(
        OUT / "thresholds.json",
        {
            "dataset": DS,
            "model": LABEL,
            "model_sha256": sha,
            "best_iteration": best,
            "seed": info["seed"],
            "val_pr_auc_recomputed": pr,
            "val_pr_auc_in_confirm_json": recorded,
            "tuned_on": "val (HI-Medium validation rows, this model's own scores)",
            "k_alerts_per_day": K_ALERTS_PER_DAY,
            "val_rows": int(len(frame)),
            "banks": per_bank,
            **common.provenance(),
        },
    )
    for bank, cfg in per_bank.items():
        print(f"bank {bank}: F1-optimal threshold {cfg['f1_optimal']['threshold']:.6f}")
    print(f"validation PR-AUC of the saved file {pr:.6f} (confirm.json {recorded:.6f})")
    return 0


def final_step() -> int:
    from batch.spark import common
    from eval import model_eval

    common.require_data_root()
    booster, best, sha, _ = load_t()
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


def export_step() -> int:
    """model_T/aml-xgb.ubj + report.json, the layout `infra/sagemaker/score.py` loads."""
    import shutil

    import xgboost as xgb

    from batch.spark import common
    from ml import data

    _, best, sha, path = load_t()
    MODEL_DIR_T.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(path, MODEL_DIR_T / "aml-xgb.ubj")
    (MODEL_DIR_T / "report.json").write_text(
        json.dumps(
            {
                "model": LABEL,
                "features": data.feature_names(),
                "best_iteration": best,
                "xgboost": xgb.__version__,
                "sha256": sha,
                **common.provenance(),
            },
            indent=2,
        )
    )
    print(f"saved T (best iteration {best}) to {MODEL_DIR_T}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("step", choices=["thresholds", "final", "export"])
    args = parser.parse_args(argv)
    return {"thresholds": thresholds_step, "final": final_step, "export": export_step}[args.step]()


if __name__ == "__main__":
    raise SystemExit(main())
