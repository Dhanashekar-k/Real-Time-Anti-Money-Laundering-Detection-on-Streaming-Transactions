# ruff: noqa: E501
"""M13 (D96): the tuned model T evaluated on HI-Large, next to L and S (D90, D94).

    uv run python -m eval.m13_cross_eval --scores var/m13/scores --labels var/m12/labels

Inputs: the scoring job's `(tx_id, score_T, r5_alert)` Parquet (T alone) and the HI-Large labels
read ONCE for D94 (`var/m12/labels`, `results/M12/hi_large/labels_read.json`): no new label read.
The evaluation is `eval.m12_cross_eval.evaluate`, unchanged: T1 = T's own HI-Medium validation-chosen
per-bank thresholds (`results/M13/hi_medium/tuned_model/thresholds.json`), frozen; T2 = re-picked on
HI-Large's VALIDATION rows; HI-Large test all rows and without the sparse tail days; PR-AUC over all
scored rows (labelled). L and S are read back from `results/M12/hi_large/cross_eval.json` (D94) and
shown next to T; nothing about them is recomputed. Writes `results/M13/hi_large/cross_eval.json`.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

from eval import m12_cross_eval as base

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results" / "M13" / "hi_large"
T_DIR = ROOT / "results" / "M13" / "hi_medium" / "tuned_model"
D94 = ROOT / "results" / "M12" / "hi_large" / "cross_eval.json"
THRESHOLD_RULES = ("T1_hi_medium_frozen", "T2_hi_large_val_recalibrated")


def t_thresholds() -> dict[str, float]:
    doc = json.loads((T_DIR / "thresholds.json").read_text())
    return {b: float(v["f1_optimal"]["threshold"]) for b, v in doc["banks"].items()}


def join(scores: Path, labels: Path) -> dict[str, np.ndarray]:
    s = base.load_parquet_dir(scores, ["tx_id", "score_T", "r5_alert"], "scores-*.parquet")
    lab = base.load_parquet_dir(labels, ["tx_id", "y", "split", "bank", "event_ts_ms"])
    o1, o2 = np.argsort(s["tx_id"], kind="stable"), np.argsort(lab["tx_id"], kind="stable")
    s = {k: v[o1] for k, v in s.items()}
    lab = {k: v[o2] for k, v in lab.items()}
    if len(s["tx_id"]) != len(lab["tx_id"]) or not np.array_equal(s["tx_id"], lab["tx_id"]):
        raise SystemExit("the scored tx_ids and the label tx_ids are not the same set")
    if np.any(np.diff(s["tx_id"]) <= 0):
        raise SystemExit("duplicate tx_id in the scores")
    code = {"train": 0, "val": 1, "test": 2}
    split = (
        np.array([code[v] for v in lab["split"]], dtype=np.int8)
        if lab["split"].dtype == object
        else lab["split"].astype(np.int8)
    )
    return {
        "score": s["score_T"],
        "r5": s["r5_alert"].astype(bool),
        "y": lab["y"].astype(np.int8),
        "split": split,
        "bank": (np.asarray(lab["bank"]) == "B").astype(np.int8),
        "ts": lab["event_ts_ms"].astype(np.int64),
    }


def side_by_side(t: Mapping[str, Any], d94: Mapping[str, Any]) -> dict[str, Any]:
    """T, L, S and the gaps of T to each, for the headline numbers; read from the records."""
    per = {"T": t, "L": d94["per_model"]["L"], "S": d94["per_model"]["S"]}
    rows: dict[str, Any] = {}
    for part in ("test_all", "test_without_tail"):
        rows[part] = {
            name: {
                "pr_auc": m[part]["pr_auc"],
                **{rule: m[part]["model"][rule]["f1"] for rule in THRESHOLD_RULES},
                **{
                    f"{rule}_precision": m[part]["model"][rule]["precision"]
                    for rule in THRESHOLD_RULES
                },
                **{f"{rule}_recall": m[part]["model"][rule]["recall"] for rule in THRESHOLD_RULES},
            }
            for name, m in per.items()
        }
    rows["all_scored_rows_pr_auc"] = {n: m["all_scored_rows"]["pr_auc"] for n, m in per.items()}
    gaps: dict[str, Any] = {}
    for other in ("L", "S"):
        gaps[f"T_minus_{other}"] = {
            part: {k: rows[part]["T"][k] - rows[part][other][k] for k in rows[part]["T"]}
            for part in ("test_all", "test_without_tail")
        }
        gaps[f"T_minus_{other}"]["all_scored_rows_pr_auc"] = (
            rows["all_scored_rows_pr_auc"]["T"] - rows["all_scored_rows_pr_auc"][other]
        )
    return {"values": rows, "gaps": gaps}


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--scores", type=Path, default=ROOT / "var" / "m13" / "scores")
    p.add_argument("--labels", type=Path, default=ROOT / "var" / "m12" / "labels")
    args = p.parse_args(argv)
    if not (T_DIR / "metrics.json").is_file():
        raise SystemExit("T has no HI-Medium test evaluation yet (D96 order): make m13-t-final")
    cols = join(args.scores, args.labels)
    t_result = base.evaluate(cols, t_thresholds())
    d94 = json.loads(D94.read_text())
    score_job = json.loads((OUT / "sagemaker_score.json").read_text())
    doc = {
        "check": "T, the tuned model, on HI-Large, a dataset it never saw (D96), next to L and S (D94)",
        "dataset": "hi_large",
        "model_T": json.loads((T_DIR / "thresholds.json").read_text())["model"],
        "labels": "the HI-Large labels read once for D94 (results/M12/hi_large/labels_read.json); no new read",
        "jobs": {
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
            },
        },
        "rows": int(len(cols["y"])),
        "T": t_result,
        "next_to_L_and_S": side_by_side(t_result, d94),
        "L_and_S_source": "results/M12/hi_large/cross_eval.json (D94), not recomputed",
        **common.provenance(),
    }
    common.write_json(OUT / "cross_eval.json", doc)
    t = t_result["test_all"]
    print(f"T: test PR-AUC {t['pr_auc']:.4f}; F1 under T1 {t['model'][THRESHOLD_RULES[0]]['f1']:.4f}, "
          f"under T2 {t['model'][THRESHOLD_RULES[1]]['f1']:.4f}; R5 F1 {t['rules_baseline_R5']['f1']:.4f}")  # fmt: skip
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
