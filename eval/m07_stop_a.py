"""M07 stop A: what the promotion gate's previews show, before any real verdict.

    uv run python -m eval.m07_stop_a aliases --out FILE          (before the previews)
    uv run python -m eval.m07_stop_a report --aliases-before FILE \
        --control RUN_DIR --preview RUN_DIR

It reads the `gate_dry_run_*.json` files `ml.promote --dry-run` wrote for each retrain run
directory, and writes `results/M07/<ds>/stop_a.json`: the check margins, how much the inference
time ratio moves between previews, and for the control (no new rows) whether the challenger is the
champion again: same row counts, same scores on the gate set, same trees. It reads no label and no
row of data, and it changes nothing in the registry.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from batch.spark import common
from ml import registry

SAME_ACROSS_PREVIEWS = ("gate_set", "thresholds", "config", "margins", "score_difference")


def _comparison(doc: Mapping[str, Any]) -> Any:
    """Everything that must not move between previews of one challenger: all but the timing."""
    models = tuple(
        (doc[side]["model_version"], doc[side]["pr_auc"], doc[side]["f1"])
        for side in ("champion", "challenger")
    )
    return models, {key: doc[key] for key in SAME_ACROSS_PREVIEWS}


def _median(values: Sequence[float]) -> float:
    ordered = sorted(values)
    mid = len(ordered) // 2
    return ordered[mid] if len(ordered) % 2 else (ordered[mid - 1] + ordered[mid]) / 2


def summarise_previews(docs: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    if not docs:
        raise ValueError("no preview files")
    for doc in docs:
        if not doc["dry_run"] or doc["serving_alias_moved"] or doc["held"]:
            raise ValueError("a record that is not a preview (dry run) was passed in")
    first = docs[0]
    if any(_comparison(d) != _comparison(first) for d in docs[1:]):
        raise ValueError("these previews are not of the same comparison")
    limit = first["config"]["time_factor"]
    per_preview = []
    for doc in docs:
        seconds = doc["timing_seconds"]
        champion, challenger = _median(seconds["champion"]), _median(seconds["challenger"])
        per_preview.append(
            {
                "champion_median_s": champion,
                "challenger_median_s": challenger,
                "ratio": challenger / champion,
                "champion_min_s": min(seconds["champion"]),
                "champion_max_s": max(seconds["champion"]),
                "challenger_min_s": min(seconds["challenger"]),
                "challenger_max_s": max(seconds["challenger"]),
            }
        )
    ratios = [p["ratio"] for p in per_preview]

    def floor(name: str) -> dict[str, float]:
        margin = first["margins"][name]
        tolerance = first["config"]["tolerances"][name]
        return {
            "champion": first["champion"][name],
            "challenger": first["challenger"][name],
            "margin": margin,
            "tolerance": tolerance,
            "room_before_failing": margin + tolerance,
        }

    names = [c["name"] for c in first["checks"]]
    return {
        "previews": len(docs),
        "previews_that_would_pass": sum(bool(d["promote"]) for d in docs),
        "champion_version": first["champion"]["model_version"],
        "challenger_version": first["challenger"]["model_version"],
        "challenger_build": first["challenger"]["build"],
        "gate_set": first["gate_set"],
        "thresholds": first["thresholds"],
        "pr_auc": floor("pr_auc"),
        "f1": floor("f1"),
        "score_difference": first["score_difference"],
        "inference_time": {
            "limit": limit,
            "ratio_min": min(ratios),
            "ratio_max": max(ratios),
            "previews_that_pass": sum(
                c["passed"] for d in docs for c in d["checks"] if c["name"] == "inference_time"
            ),
            "per_preview": per_preview,
        },
        "check_passes": {
            name: sum(c["passed"] for d in docs for c in d["checks"] if c["name"] == name)
            for name in names
        },
        "reasons_seen": sorted({r for d in docs for r in d["reasons"]}),
        "preview_git_shas": sorted({d["git_sha"] for d in docs}),
        "any_preview_git_dirty": any(d["git_dirty"] for d in docs),
    }


def compare_trees(champion: Sequence[str], challenger: Sequence[str]) -> dict[str, Any]:
    """Tree by tree over the challenger's rounds. The champion also keeps the extra trees early
    stopping grew past its best iteration; nobody predicts with those."""
    first_difference = next(
        (i for i in range(len(challenger)) if i >= len(champion) or champion[i] != challenger[i]),
        None,
    )
    return {
        "champion_trees": len(champion),
        "challenger_trees": len(challenger),
        "trees_compared": len(challenger),
        "identical": bool(challenger) and first_difference is None,
        "first_differing_tree": first_difference,
    }


def control_verdict(
    champion_data: Mapping[str, Any],
    trained: Mapping[str, Any],
    previews: Mapping[str, Any],
    trees: Mapping[str, Any],
) -> dict[str, Any]:
    keys = ("train_rows", "train_positives", "features_tx_snapshot_id")
    rows = {k: {"champion": champion_data[k], "challenger": trained["data"][k]} for k in keys}
    same_rows = all(v["champion"] == v["challenger"] for v in rows.values())
    difference = previews["score_difference"]
    same_scores = difference["rows_that_differ"] == 0 and difference["max_abs"] == 0
    return {
        "training_data": rows,
        "same_training_counts_and_features": same_rows,
        "same_gate_scores": same_scores,
        "same_trees": bool(trees["identical"]),
        "trees": dict(trees),
        "reproduces_champion": same_rows and same_scores and bool(trees["identical"]),
    }


def _client() -> Any:
    import mlflow
    from mlflow import MlflowClient

    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5001"))
    return MlflowClient()


def registry_state(client: Any) -> dict[str, Any]:
    versions = client.search_model_versions(f"name='{registry.MODEL_NAME}'")
    gate = {}
    for v in versions:
        tags = client.get_model_version(registry.MODEL_NAME, v.version).tags
        gate[str(v.version)] = tags.get("gate")
    return {
        "aliases": {
            k: str(v) for k, v in client.get_registered_model(registry.MODEL_NAME).aliases.items()
        },
        "verdict_tags": {version: tag for version, tag in gate.items() if tag},
    }


def _trees(client: Any, version: str, rounds: int | None = None) -> list[str]:
    import mlflow.xgboost

    booster = mlflow.xgboost.load_model(f"models:/{registry.MODEL_NAME}/{version}")
    dump = booster.get_dump(with_stats=True)
    return dump if rounds is None else dump[:rounds]


def _previews(run_dir: Path) -> tuple[dict[str, Any], list[str]]:
    files = sorted(run_dir.glob("gate_dry_run_*.json"))
    summary = summarise_previews([json.loads(f.read_text()) for f in files])
    if (run_dir / "gate.json").exists():
        raise RuntimeError(f"{run_dir} holds a verdict (gate.json): stop A is previews only")
    return summary, [str(f.relative_to(common.ROOT)) for f in files]


def report(ds: str, control_dir: Path, preview_dir: Path, aliases_before: Path) -> Path:
    client = _client()
    champion_doc = json.loads((common.ROOT / "results" / "M02" / ds / "train.json").read_text())
    runs: dict[str, Any] = {}
    for name, run_dir in (("control", control_dir), ("with_newer_truth", preview_dir)):
        trained = json.loads((run_dir / "train.json").read_text())
        summary, files = _previews(run_dir)
        trees = compare_trees(
            _trees(client, summary["champion_version"]),
            _trees(client, summary["challenger_version"]),
        )
        runs[name] = {
            "as_of": trained["config"]["as_of"],
            "run_dir": str(run_dir.relative_to(common.ROOT)),
            "retrain_git_sha": trained["git_sha"],
            "train_rows": trained["data"]["train_rows"],
            "train_positives": trained["data"]["train_positives"],
            "test_access_log_lines": trained["test_access_log_lines"],
            "preview_files": files,
            **summary,
        }
        if name == "control":
            runs[name]["control"] = control_verdict(champion_doc["data"], trained, summary, trees)
        else:
            runs[name]["trees_vs_champion"] = trees
    before = json.loads(aliases_before.read_text())
    after = registry_state(client)
    out = common.ROOT / "results" / "M07" / ds / "stop_a.json"
    common.write_json(
        out,
        {
            **common.provenance(),
            "dataset": ds,
            "what": "gate previews (dry runs) with no analyst decisions; no verdict recorded",
            "config": {"previews_per_challenger": runs["control"]["previews"]},
            "registry": {
                "before": before,
                "after": after,
                "serving_alias_unchanged": before["aliases"].get(registry.SCORER_ALIAS)
                == after["aliases"].get(registry.SCORER_ALIAS),
                "no_new_verdict": before["verdict_tags"] == after["verdict_tags"],
            },
            "runs": runs,
        },
    )
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="command", required=True)
    snapshot = sub.add_parser("aliases", help="record the registry's aliases and verdict tags")
    snapshot.add_argument("--out", required=True, type=Path)
    rep = sub.add_parser("report")
    rep.add_argument("--ds", default="hi_small")
    rep.add_argument("--control", required=True, type=Path)
    rep.add_argument("--preview", required=True, type=Path)
    rep.add_argument("--aliases-before", required=True, type=Path)
    args = p.parse_args(argv)
    if args.command == "aliases":
        common.write_json(args.out, registry_state(_client()))
        print(args.out.read_text())
        return 0
    print(report(args.ds, args.control.resolve(), args.preview.resolve(), args.aliases_before))
    return 0


if __name__ == "__main__":
    sys.exit(main())
