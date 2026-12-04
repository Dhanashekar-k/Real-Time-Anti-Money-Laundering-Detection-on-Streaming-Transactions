"""The budget-rule threshold of each bank under another owner split, no retrain (M10 A4, D87 d).

    make budget-threshold BANK=C OWNERS=3 DS=hi_small      # prints that bank's block
    uv run python -m ops.budget_threshold --ds hi_small --owners 3 [--bank C]

M02's budget rule (`ml.thresholds.budget`): the cut that gives at most K alerts a day (K from
`config/thresholds_<ds>.yaml`, 200) on average over the bank's validation days. Here the banks are
the owners of `--owners 3` (the same hash as the lake's owner, modulo 3, D87 b) instead of A and B.

The scores are the registered champion's (`champion_<ds>` alias, v3) on the validation split, scored
again with the saved model: nothing is retrained and `ml/` is not changed. A control runs the same
code with `--owners 2` and the lake's own owner column and must reproduce the budget thresholds of
`config/thresholds_<ds>.yaml` (a different champion, features or rule would not).

Writes `results/M10/<ds>/thresholds_owners<N>.json` in the shape of `config/thresholds_<ds>.yaml`
(`meta`, `banks.<id>.budget`), so `make seed-thresholds MODE=budget FILE=...` can seed it; its
`meta.variant` keeps the version name distinct from the rows already seeded. Validation rows only.
"""

from __future__ import annotations

import argparse
import os
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np
import yaml

from ml import thresholds
from stream.replayer import owners as owners_mod

ROOT = Path(__file__).resolve().parents[1]
TOLERANCE = 1e-12


def budget_by_owner(
    banks: Sequence[str], score: np.ndarray, ts: np.ndarray, k_per_day: int
) -> dict[str, dict[str, Any]]:
    """`ml.thresholds.budget` per owner, with the bank's validation rows and share added."""
    banks_arr = np.asarray(list(banks))
    out: dict[str, dict[str, Any]] = {}
    for bank in sorted(set(banks_arr.tolist())):
        mask = banks_arr == bank
        block = thresholds.budget(score[mask], ts[mask], k_per_day)
        out[bank] = {
            "budget": {**block, "val_rows": int(mask.sum()), "val_share": float(mask.mean())}
        }
    return out


def compare_with_config(
    recomputed: dict[str, dict[str, Any]], config_doc: dict[str, Any]
) -> dict[str, Any]:
    """The owners-2 control: each bank's recomputed budget threshold against the committed one."""
    rows = {}
    for bank, block in config_doc["banks"].items():
        want = float(block["budget"]["threshold"])
        got = float(recomputed[bank]["budget"]["threshold"])
        rows[bank] = {"config": want, "recomputed": got, "abs_diff": abs(got - want)}
    worst = max(r["abs_diff"] for r in rows.values())
    return {"banks": rows, "max_abs_diff": worst, "matches": worst <= TOLERANCE}


def score_validation(ds: str) -> tuple[np.ndarray, Any, str]:
    import mlflow
    import mlflow.xgboost
    from mlflow import MlflowClient

    from ml import data, promote, registry

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5001"))
    version = registry.resolve_version(MlflowClient(), ds)
    booster = mlflow.xgboost.load_model(registry.model_uri(ds))
    if list(booster.feature_names) != data.feature_names():
        raise RuntimeError(f"model v{version}: feature names differ from the spec")
    gate = data.read_matrix(ds, "val", extra_raw_columns=("sender_bank",))
    scores = promote.predict(booster, int(booster.best_iteration), gate.x)
    return scores, gate.meta, version


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ds", default="hi_small")
    parser.add_argument("--owners", type=int, default=3, choices=owners_mod.SUPPORTED)
    parser.add_argument("--bank", help="print only this bank's block (all banks are written)")
    args = parser.parse_args(argv)
    names = owners_mod.bank_names(args.owners)
    if args.bank and args.bank not in names:
        parser.error(f"--bank must be one of {names} with --owners {args.owners}")

    common.require_data_root()
    config_doc = yaml.safe_load((ROOT / "config" / f"thresholds_{args.ds}.yaml").read_text())
    k = int(config_doc["meta"]["k_alerts_per_day"])
    scores, meta, version = score_validation(args.ds)
    if str(version) != str(config_doc["meta"]["model_version"]):
        raise RuntimeError(
            f"champion is v{version}, config/thresholds_{args.ds}.yaml was tuned for "
            f"v{config_doc['meta']['model_version']}"
        )
    ts = meta["event_ts_ms"].to_numpy()

    control = compare_with_config(
        budget_by_owner(meta["bank"].astype(str).tolist(), scores, ts, k), config_doc
    )
    if not control["matches"]:
        raise RuntimeError(f"the owners-2 control does not reproduce the config: {control}")
    owner_of = [owners_mod.owner_bank_id(str(b), args.owners) for b in meta["sender_bank"]]
    by_bank = budget_by_owner(owner_of, scores, ts, k)

    doc = {
        "meta": {
            "dataset": args.ds,
            "model": config_doc["meta"]["model"],
            "model_version": str(version),
            "tuned_on": "val",
            "k_alerts_per_day": k,
            "rule": "alert when score >= threshold",
            "variant": f"owners{args.owners}",
            "owners": args.owners,
            "owner_rule": "last hex digit of md5(sender_bank) modulo owners (0 A, 1 B, 2 C)",
            "scores": "the registered champion re-scoring the validation split; nothing retrained",
        },
        "banks": by_bank,
        "control_owners2_reproduces_config": control,
        "validation_rows": int(len(scores)),
        **common.provenance(),
    }
    out = ROOT / "results" / "M10" / args.ds / f"thresholds_owners{args.owners}.json"
    common.write_json(out, doc)
    shown = {args.bank: by_bank[args.bank]} if args.bank else by_bank
    for bank, block in shown.items():
        b = block["budget"]
        print(
            f"bank {bank}: threshold {b['threshold']:.12f}  alerts {b['alerts']} of target "
            f"{b['target_alerts']} over {b['n_days']} days ({b['alerts_per_day']:.1f}/day)  "
            f"val rows {b['val_rows']} ({100 * b['val_share']:.1f}%)"
            + (f"  note: {b['note']}" if b["note"] else "")
        )
    print(f"control (owners 2 vs config): max |diff| {control['max_abs_diff']:.2e}")
    print(f"-> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
