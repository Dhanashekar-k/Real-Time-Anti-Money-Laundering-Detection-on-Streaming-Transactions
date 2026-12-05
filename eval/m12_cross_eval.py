"""M12 step 5: two HI-Medium models evaluated on HI-Large, a dataset neither ever saw (D90, D93).

    uv run python -m eval.m12_cross_eval --scores var/m12/scores --labels var/m12/labels

Two models (D93), neither preferred: L, the local champion (`aml-xgb` v5), and S, the model the
same recipe produced on SageMaker. Every metric is reported for both, and the gap S - L next to it.

Inputs: the scoring job's `(tx_id, score_L, score_S, r5_alert)` Parquet and the labels read from
the Glue `raw_transactions` through Athena (`tx_id, y, split, bank, event_ts_ms`). Labels are
joined only here. One run; whatever it gives is written to `results/M12/hi_large/cross_eval.json`.

  T1 = the model's own HI-Medium validation-chosen per-bank F1-optimal thresholds, frozen (L: the
       champion's, `results/M02/hi_medium/thresholds.json`; S: `results/M12/hi_medium/
       sagemaker_model/thresholds.json`, chosen the same way on S's validation scores).
  T2 = the same procedure (`ml.thresholds.per_bank`) re-run on HI-Large's VALIDATION rows.
Evaluation rows: the HI-Large TEST split, all rows and without the sparse tail days (the rule of
`batch/spark/eda.py` on per-day row counts). Also PR-AUC over ALL scored rows, labelled as such.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results" / "M12" / "hi_large"
DAY_MS = 86_400_000
SPLITS = ("train", "val", "test")
BANKS = ("A", "B")


def tail_days(ts: np.ndarray) -> dict[str, Any]:
    """The sparse leading and trailing days, from per-day ROW COUNTS only (no label)."""
    from batch.spark import eda

    day, count = np.unique(np.asarray(ts) // DAY_MS, return_counts=True)
    epoch = date(1970, 1, 1)
    days = [
        ((epoch + timedelta(days=int(d))).isoformat(), int(c))
        for d, c in zip(day, count, strict=True)
    ]
    found = eda.find_sparse_days(days)
    found["n_days"] = len(days)
    found["rows_per_day"] = days
    return found


def tail_mask(ts: np.ndarray, sparse: Mapping[str, Any]) -> np.ndarray:
    """True for the rows NOT on a sparse day."""
    epoch = date(1970, 1, 1)
    bad = {(date.fromisoformat(d) - epoch).days for d in [*sparse["leading"], *sparse["trailing"]]}
    return ~np.isin(np.asarray(ts) // DAY_MS, list(bad))


def alerts_at(score: np.ndarray, bank: np.ndarray, thresholds: Mapping[str, float]) -> np.ndarray:
    thr = np.where(bank == 0, thresholds["A"], thresholds["B"]).astype(np.float64)
    return score.astype(np.float64) >= thr


def point(y: np.ndarray, alert: np.ndarray, ts: np.ndarray) -> dict[str, Any]:
    from ml import metrics

    tp, fp, fn, _ = metrics.confusion(y, alert)
    p, r, f1 = metrics.prf1(tp, fp, fn)
    return {
        "alerts": int(alert.sum()), "tp": tp, "fp": fp, "fn": fn, "precision": p, "recall": r,
        "f1": f1, "alerts_per_day": metrics.alerts_per_day(ts, alert),
    }  # fmt: skip


def slice_report(
    y: np.ndarray,
    score: np.ndarray,
    bank: np.ndarray,
    ts: np.ndarray,
    r5: np.ndarray,
    thresholds: Mapping[str, Mapping[str, float]],
) -> dict[str, Any]:
    """PR-AUC, the model under each threshold rule, R5, and the equal-alert-volume point."""
    from sklearn.metrics import average_precision_score, roc_auc_score

    from eval import model_eval

    out: dict[str, Any] = {
        "rows": int(len(y)),
        "positives": int(y.sum()),
        "pr_auc": float(average_precision_score(y, score)),
        "roc_auc": float(roc_auc_score(y, score)),
        "model": {
            name: point(y, alerts_at(score, bank, thr), ts) for name, thr in thresholds.items()
        },
        "rules_baseline_R5": point(y, r5, ts),
    }
    matched = model_eval.matched_recall_slice(y, score, ts, r5)
    matched.pop("pr_curve", None)
    base = out["rules_baseline_R5"]
    at = matched["at_matched_alerts"]
    out["at_rules_alert_volume"] = {
        "label": "threshold set on these rows by matching R5's alert count (comparison only)",
        **{k: matched[k] for k in ("at_matched_alerts", "at_matched_recall")},
        "tp_ratio": (at["tp"] / base["tp"]) if at and base["tp"] else None,
        "fp_reduction": (1 - at["fp"] / base["fp"]) if at and base["fp"] else None,
    }
    return out


def evaluate(cols: Mapping[str, np.ndarray], t1: Mapping[str, float]) -> dict[str, Any]:
    """`cols`: score, r5, y, split (0 train, 1 val, 2 test), bank (0 A, 1 B), ts. One pass, D90."""
    import pandas as pd

    from ml import thresholds as thr_mod

    score, y, split, bank, ts, r5 = (cols[k] for k in ("score", "y", "split", "bank", "ts", "r5"))
    sparse = tail_days(ts)
    val = split == 1
    frame = pd.DataFrame(
        {
            "bank": np.where(bank[val] == 0, "A", "B"),
            "y": y[val],
            "score": score[val],
            "ts": ts[val],
        }
    )
    t2_full = thr_mod.per_bank(frame)
    t2 = {b: float(t2_full[b]["f1_optimal"]["threshold"]) for b in BANKS}
    rules = {"T1_hi_medium_frozen": dict(t1), "T2_hi_large_val_recalibrated": t2}
    test = split == 2
    keep = tail_mask(ts, sparse)
    out: dict[str, Any] = {
        "thresholds": {
            **rules,
            "T2_details": {b: t2_full[b] for b in BANKS},
            "budget_k200_under_T2": {b: t2_full[b]["budget"] for b in BANKS},
        },
        "sparse_days": {
            k: sparse[k]
            for k in (
                "fraction",
                "reference_rows_per_day",
                "threshold_rows",
                "leading",
                "trailing",
                "n_days",
            )
        },  # fmt: skip
        "split_rows": {name: int((split == i).sum()) for i, name in enumerate(SPLITS)},
        "split_positives": {name: int(y[split == i].sum()) for i, name in enumerate(SPLITS)},
    }
    for label, mask in (("test_all", test), ("test_without_tail", test & keep)):
        out[label] = slice_report(y[mask], score[mask], bank[mask], ts[mask], r5[mask], rules)
    from sklearn.metrics import average_precision_score

    out["all_scored_rows"] = {
        "label": "includes HI-Large train/val rows; the model never saw any HI-Large row",
        "rows": int(len(y)),
        "positives": int(y.sum()),
        "pr_auc": float(average_precision_score(y, score)),
        "pr_auc_by_split": {
            name: float(average_precision_score(y[split == i], score[split == i]))
            for i, name in enumerate(SPLITS)
        },
    }
    return out


def load_parquet_dir(
    path: Path, columns: list[str], pattern: str | None = None
) -> dict[str, np.ndarray]:
    """Read a directory of Parquet files; `pattern` (a glob under `path`) skips the job's JSON."""
    import pyarrow.parquet as pq

    source = sorted(str(p) for p in path.rglob(pattern)) if pattern else path
    table = pq.read_table(source, columns=columns)
    return {c: table.column(c).to_numpy() for c in columns}


def join(scores: Path, labels: Path) -> dict[str, np.ndarray]:
    s = load_parquet_dir(scores, ["tx_id", "score_L", "score_S", "r5_alert"], "scores-*.parquet")
    lab = load_parquet_dir(labels, ["tx_id", "y", "split", "bank", "event_ts_ms"])
    o1, o2 = np.argsort(s["tx_id"], kind="stable"), np.argsort(lab["tx_id"], kind="stable")
    s = {k: v[o1] for k, v in s.items()}
    lab = {k: v[o2] for k, v in lab.items()}
    if len(s["tx_id"]) != len(lab["tx_id"]) or not np.array_equal(s["tx_id"], lab["tx_id"]):
        raise SystemExit("the scored tx_ids and the label tx_ids are not the same set")
    if np.any(np.diff(s["tx_id"]) <= 0):
        raise SystemExit("duplicate tx_id in the scores")
    split_code = {"train": 0, "val": 1, "test": 2}
    return {
        "score_L": s["score_L"],
        "score_S": s["score_S"],
        "r5": s["r5_alert"].astype(bool),
        "y": lab["y"].astype(np.int8),
        "split": np.array([split_code[v] for v in lab["split"]], dtype=np.int8)
        if lab["split"].dtype == object
        else lab["split"].astype(np.int8),
        "bank": (np.asarray(lab["bank"]) == "B").astype(np.int8),
        "ts": lab["event_ts_ms"].astype(np.int64),
    }


MODELS = ("L", "S")
S_DIR = ROOT / "results" / "M12" / "hi_medium" / "sagemaker_model"
GAP_KEYS = (
    ("test_all", "pr_auc"),
    ("test_without_tail", "pr_auc"),
)


def s_thresholds() -> dict[str, float]:
    doc = json.loads((S_DIR / "thresholds.json").read_text())
    return {b: float(v["f1_optimal"]["threshold"]) for b, v in doc["banks"].items()}


def gaps(per_model: Mapping[str, Mapping[str, Any]]) -> dict[str, Any]:
    """S - L for the headline numbers; a reproducibility finding, not a ranking (D93)."""
    out: dict[str, Any] = {}
    for part in ("test_all", "test_without_tail"):
        l_, s_ = per_model["L"][part], per_model["S"][part]
        out[part] = {"pr_auc": s_["pr_auc"] - l_["pr_auc"]}
        for rule in l_["model"]:
            out[part][f"f1_{rule}"] = s_["model"][rule]["f1"] - l_["model"][rule]["f1"]
    out["all_scored_rows_pr_auc"] = (
        per_model["S"]["all_scored_rows"]["pr_auc"] - per_model["L"]["all_scored_rows"]["pr_auc"]
    )
    return out


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common
    from eval.m12_match import frozen_thresholds

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--scores", type=Path, default=ROOT / "var" / "m12" / "scores")
    p.add_argument("--labels", type=Path, default=ROOT / "var" / "m12" / "labels")
    args = p.parse_args(argv)
    match = json.loads((OUT / "match_check.json").read_text())
    if match.get("passed"):
        raise SystemExit("match_check.json says PASSED: this is the D93 (two-model) evaluation")
    if not (S_DIR / "metrics.json").is_file():
        raise SystemExit(
            "S has no HI-Medium test evaluation yet (D93 order): make sagemaker-s-final"
        )
    t1 = {"L": frozen_thresholds(), "S": s_thresholds()}
    cols = join(args.scores, args.labels)
    per_model: dict[str, dict[str, Any]] = {}
    for name in MODELS:
        view = {**cols, "score": cols[f"score_{name}"]}
        per_model[name] = evaluate(view, t1[name])
    train = json.loads((OUT / "sagemaker_train.json").read_text())
    score_job = json.loads((OUT / "sagemaker_score.json").read_text())
    doc = {
        "check": "L and S on HI-Large, a dataset neither model ever saw (D90, D93); no preference",
        "dataset": "hi_large",
        "models": {
            "L": "aml-xgb v5, the local champion (the shipped model)",
            "S": f"SageMaker-trained, same recipe: job {train['job']}",
            "match_check": "results/M12/hi_large/match_check.json (failed; D92, D93)",
        },
        "jobs": {
            "training_S": {
                k: train[k] for k in ("job", "instance_type", "billable_seconds", "usd")
            },
            "scoring_instances": json.loads((OUT / "scoring_instances.json").read_text())[
                "instances"
            ],
            "scoring": {
                k: score_job[k]
                for k in (
                    "job",
                    "instance_type",
                    "instances",
                    "billable_seconds_per_instance",
                    "usd",
                )
            },  # fmt: skip
        },
        "rows": int(len(cols["y"])),
        "per_model": per_model,
        "gap_S_minus_L": gaps(per_model),
        **common.provenance(),
    }
    common.write_json(OUT / "cross_eval.json", doc)
    for name in MODELS:
        t = per_model[name]["test_all"]
        print(f"{name}: test PR-AUC {t['pr_auc']:.4f}; F1 under T1 "
              f"{t['model']['T1_hi_medium_frozen']['f1']:.4f}, under T2 "
              f"{t['model']['T2_hi_large_val_recalibrated']['f1']:.4f}; R5 F1 "
              f"{t['rules_baseline_R5']['f1']:.4f}")  # fmt: skip
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
