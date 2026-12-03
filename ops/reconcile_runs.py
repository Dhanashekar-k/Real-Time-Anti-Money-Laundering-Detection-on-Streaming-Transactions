"""Row-level diff of two runs' scores and alerts, by tx_id (M09 B4.5: fault at scale).

    uv run python -m ops.reconcile_runs RUN_A RUN_B [--tolerance 0.0] [--out results/M09/x.json]

A run is a directory with `scores.csv` (`tx_id,score`) and `alerts.csv` (`tx_id`, more columns are
ignored). The fault run (a broker pod and a TaskManager pod deleted) and the clean run of the same
1-day slice must agree: every tx_id scored in one is scored in the other with the same score, and
the same transactions raised an alert. There was no run-vs-run tool before this one (`make
reconcile` is still a stub for M8); it only compares two exports, it does not produce them.
Exit code 1 when anything differs, so it can gate a script.
"""

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import pandas as pd


def _load(run: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    scores = pd.read_csv(run / "scores.csv", dtype={"tx_id": "int64", "score": "float64"})
    alerts = pd.read_csv(run / "alerts.csv", usecols=["tx_id"], dtype={"tx_id": "int64"})
    return scores, alerts


def diff_runs(
    a: tuple[pd.DataFrame, pd.DataFrame],
    b: tuple[pd.DataFrame, pd.DataFrame],
    tolerance: float = 0.0,
    listed: int = 20,
) -> dict[str, Any]:
    """Counts and the first differing rows. Duplicated tx_ids in one run are reported, not merged
    (a run that scored a transaction twice is not the same as one that scored it once)."""
    (scores_a, alerts_a), (scores_b, alerts_b) = a, b
    dup = {
        "scores_a": int(scores_a["tx_id"].duplicated().sum()),
        "scores_b": int(scores_b["tx_id"].duplicated().sum()),
        "alerts_a": int(alerts_a["tx_id"].duplicated().sum()),
        "alerts_b": int(alerts_b["tx_id"].duplicated().sum()),
    }
    sa = scores_a.drop_duplicates("tx_id").set_index("tx_id")["score"]
    sb = scores_b.drop_duplicates("tx_id").set_index("tx_id")["score"]
    only_a = sorted(set(sa.index) - set(sb.index))
    only_b = sorted(set(sb.index) - set(sa.index))
    both = sa.index.intersection(sb.index)
    delta = (sa.loc[both] - sb.loc[both]).abs()
    differing = delta[delta > tolerance]
    set_a, set_b = set(alerts_a["tx_id"]), set(alerts_b["tx_id"])
    alert_only_a, alert_only_b = sorted(set_a - set_b), sorted(set_b - set_a)
    equal = not (
        only_a or only_b or len(differing) or alert_only_a or alert_only_b or any(dup.values())
    )
    return {
        "scores": {"a": len(sa), "b": len(sb), "common": len(both)},
        "alerts": {"a": len(set_a), "b": len(set_b)},
        "tolerance": tolerance,
        "scored_only_in_a": {"count": len(only_a), "first": only_a[:listed]},
        "scored_only_in_b": {"count": len(only_b), "first": only_b[:listed]},
        "score_differs": {
            "count": int(len(differing)),
            "max_abs_difference": float(delta.max()) if len(delta) else 0.0,
            "first": [
                {"tx_id": int(t), "a": float(sa.loc[t]), "b": float(sb.loc[t])}
                for t in differing.index[:listed]
            ],
        },
        "alert_only_in_a": {"count": len(alert_only_a), "first": alert_only_a[:listed]},
        "alert_only_in_b": {"count": len(alert_only_b), "first": alert_only_b[:listed]},
        "duplicate_tx_ids": dup,
        "equal": equal,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("run_a", type=Path)
    p.add_argument("run_b", type=Path)
    p.add_argument("--tolerance", type=float, default=0.0, help="largest allowed |score a - b|")
    p.add_argument("--out", type=Path)
    args = p.parse_args(argv)
    doc = {
        "run_a": str(args.run_a),
        "run_b": str(args.run_b),
        **diff_runs(_load(args.run_a), _load(args.run_b), args.tolerance),
    }
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(doc, indent=2) + "\n")
    print(json.dumps(doc, indent=2))
    return 0 if doc["equal"] else 1


if __name__ == "__main__":
    sys.exit(main())
