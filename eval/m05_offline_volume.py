"""How many alerts would the champion raise on the SAME messages a latency cell replayed? (D59)

    uv run python -m eval.m05_offline_volume --ds hi_small

The latency cells start Flink with an empty state, so their features (and alert counts) are not
the ones the model was trained on. This scores the exact tx_id range each cell replayed with
Spark's `features_tx` (the training-time values, full history) and the same per-bank thresholds,
and puts the count next to the cell's own alert count. The difference is the cold-start effect on
volume; it is measured, not assumed. Range and thresholds come from the matrix JSON and the YAML.
Writes results/M05/<ds>/offline_volume.json.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

CHUNK = 100_000


def compare_sets(offline: list[int], cell: list[int] | None) -> dict:
    """tx_id SETS, not only counts: equal counts could hide a different alert set."""
    if cell is None:
        return {"alert_sets": "not compared (the cell recorded no tx_ids)"}
    a, b = set(offline), set(cell)
    return {
        "same_alert_set": a == b,
        "offline_only_tx_ids": sorted(a - b)[:20],
        "offline_only_count": len(a - b),
        "cell_only_tx_ids": sorted(b - a)[:20],
        "cell_only_count": len(b - a),
    }


def main(argv: list[str] | None = None) -> int:
    import mlflow
    import numpy as np
    import xgboost as xgb
    import yaml

    from batch.spark import common
    from eval import m05_feed
    from ml import registry
    from services.common import provenance, settings
    from services.scorer import core
    from services.scorer.main import feature_names_for, mlflow_registry

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    common.require_data_root()
    if common.git_dirty() and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    matrix = json.loads(
        (common.ROOT / "results" / "M05" / args.ds / "latency_matrix.json").read_text()
    )
    thr_doc = yaml.safe_load((common.ROOT / "config" / f"thresholds_{args.ds}.yaml").read_text())
    thr = {b: float(v["f1_optimal"]["threshold"]) for b, v in thr_doc["banks"].items()}
    mlflow.set_tracking_uri(settings.MLFLOW_URI)
    version = registry.resolve_version(mlflow.MlflowClient(), args.ds)
    _, load = mlflow_registry(registry.SCORER_ALIAS, settings.MLFLOW_URI, feature_names_for)
    attestation = provenance.attest(args.ds, version, settings.MLFLOW_URI)  # refuses a dirty model
    bundle = load(version)

    out = []
    cache: dict[tuple[int, int], tuple[int, int, list[int]]] = {}
    for c in matrix["cells"]:
        rep = c.get("replay")
        if not rep:
            continue
        lo = min(rep["first_tx_id"].values())
        hi = max(rep["last_tx_id"].values()) + 1
        if (lo, hi) not in cache:
            n = alerts = 0
            ids: list[int] = []
            for a in range(lo, hi, CHUNK):
                rows = m05_feed.feature_rows(args.ds, a, min(a + CHUNK, hi), now_ms=0)
                # the booster's own predict on trees 0..best, not core.score_batch (independent)
                d = xgb.DMatrix(
                    core.matrix(rows, len(bundle.feature_names)),
                    feature_names=bundle.feature_names,
                    missing=np.nan,
                )
                scores = bundle.booster.predict(d, iteration_range=bundle.iteration_range)
                n += len(rows)
                hit = [r["tx_id"] for r, v in zip(rows, scores, strict=True)
                       if float(v) >= thr[r["bank_id"]]]  # fmt: skip
                alerts += len(hit)
                ids.extend(hit)
            cache[(lo, hi)] = (n, alerts, ids)
        n, alerts, offline_ids = cache[(lo, hi)]
        out.append(
            {
                "cell": c["label"], "tx_id_range": [lo, hi], "rows": n,
                "offline_alerts_full_history": alerts,
                "cell_alerts_flink_state": c["latency"]["all_alerts"]["alerts"],
                "cell_warmed": c["warmed"],
                **compare_sets(offline_ids, c.get("alert_tx_ids")),
            }
        )  # fmt: skip
        print(out[-1], flush=True)
    from pyiceberg.catalog.sql import SqlCatalog

    cat = SqlCatalog("lake", uri=common.pyiceberg_uri(), warehouse=f"file://{common.WAREHOUSE}")
    head = (
        cat.load_table(f"aml_{args.ds}.raw_transactions")
        .scan(row_filter="tx_id < 30000", selected_fields=("tx_id", "event_ts_ms"))
        .to_arrow()
    )
    span_min = (
        max(head["event_ts_ms"].to_pylist()) - min(head["event_ts_ms"].to_pylist())
    ) / 60000  # fmt: skip
    doc = {
        "dataset": args.ds,
        "model_version": version,
        "attestation": attestation,
        "event_minutes_spanned_by_the_first_30000_rows": span_min,
        "thresholds_f1_optimal": thr,
        "note": (
            "offline = the champion on features_tx (full history, training-time values). A cell "
            "that ended before its last 2 event-minutes cleared the watermark leaves a few "
            "hundred rows unscored (scores_below_canonical in the matrix). The offline scores "
            "are the booster's own predict on trees 0..best_iteration, not core.score_batch."
        ),
        "cells": out,
        **common.provenance(),
    }
    dst = common.ROOT / "results" / "M05" / args.ds / "offline_volume.json"
    common.write_json(dst, doc)
    print(f"wrote {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
