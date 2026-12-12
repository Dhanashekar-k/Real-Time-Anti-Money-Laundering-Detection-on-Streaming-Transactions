"""Fit the watermark-wait model to a run's per-record table (P2-B01.6).

    uv run python -m ops.latency_fit --run <id>        # make latency-fit RUN=<id>

Reads `results/V2/b01/<run>/latency.parquet` (`ops/latency_table.py`) and writes `latency_fit.json`
next to it. Compares the MEASURED wait `features_ts_ms - connector_ts_ms` with the model's
`predicted_watermark_wait_ms`, and reports the two gaps the model does not predict as
distributions: `scorer_recv_ts_ms - features_ts_ms` (commit wait and transit) and
`scored_ts_ms - scorer_recv_ts_ms` (decode and batch work; inference is NOT in it, see
contracts/timestamps.md).

Definitions (so a number is never read two ways):
  - error = predicted - measured, in ms; positive = the model over-predicts.
  - `r2` = 1 - SS_res / SS_tot with SS_tot against the mean of the measured values. It can be
    negative; it is `None` when the measured values do not vary.
  - `median_abs_err`, `p95_abs_err`: of |error|, the 95th is numpy's linear percentile.
  - `signed_bias` = mean error. `signed_bias_by_partition` = the same per `src_partition` of
    `tx.scores` (NOT the `tx.canonical` partition the watermark is per; it locates a skewed scorer
    partition, not a skewed watermark).
  - `median_abs_rel_err` = median of |error| / predicted over rows with predicted > 0. How the
    gate "median abs error <= 15% of the prediction" reads this is the owner's call.
Rows without a prediction are counted (`n_without_prediction`), never fitted, and a table with no
prediction gives `None` for every statistic, not a zero.
"""

from __future__ import annotations

import argparse
import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "V2" / "b01"
PERCENTILES = (50, 90, 95, 99)


def _gap(a: np.ndarray, b: np.ndarray) -> dict[str, Any]:
    """Distribution of `a - b` over the rows where both exist (nulls are NaN)."""
    ok = ~(np.isnan(a) | np.isnan(b))
    d = (a - b)[ok]
    if d.size == 0:
        return {"n": 0}
    return {
        "n": int(d.size),
        "n_negative": int((d < 0).sum()),
        "min": float(d.min()),
        **{f"p{p}": float(np.percentile(d, p)) for p in PERCENTILES},
        "max": float(d.max()),
        "mean": float(d.mean()),
    }


def _col(table: Any, name: str) -> np.ndarray:
    return np.array(table.column(name).to_pylist(), dtype=float)  # None -> NaN


def fit(latency_parquet: str | Path) -> dict[str, Any]:
    """The fit of one run's `latency.parquet`; see the module docstring for the definitions."""
    import pyarrow.parquet as pq

    t = pq.read_table(latency_parquet)
    connector, features = _col(t, "connector_ts_ms"), _col(t, "features_ts_ms")
    recv, scored = _col(t, "scorer_recv_ts_ms"), _col(t, "scored_ts_ms")
    pred = _col(t, "predicted_watermark_wait_ms")
    part = np.array(t.column("src_partition").to_pylist())
    measured = features - connector
    use = ~(np.isnan(pred) | np.isnan(measured))
    out: dict[str, Any] = {
        "rows": int(t.num_rows),
        "n": int(use.sum()),
        "n_without_prediction": int((np.isnan(pred) & ~np.isnan(measured)).sum()),
        "r2": None,
        "median_abs_err": None,
        "p95_abs_err": None,
        "signed_bias": None,
        "median_abs_rel_err": None,
        "signed_bias_by_partition": {},
        "measured_wait_ms": _gap(features, connector),
        "scorer_recv_minus_features": _gap(recv, features),
        "scored_minus_scorer_recv": _gap(scored, recv),
    }
    if use.any():
        m, p, g = measured[use], pred[use], part[use]
        err = p - m
        ss_res, ss_tot = float((err**2).sum()), float(((m - m.mean()) ** 2).sum())
        out["r2"] = None if ss_tot == 0 else 1.0 - ss_res / ss_tot
        out["median_abs_err"] = float(np.median(np.abs(err)))
        out["p95_abs_err"] = float(np.percentile(np.abs(err), 95))
        out["signed_bias"] = float(err.mean())
        pos = p > 0
        if pos.any():
            out["median_abs_rel_err"] = float(np.median(np.abs(err[pos]) / p[pos]))
        out["signed_bias_by_partition"] = {
            str(int(k)): float(err[g == k].mean()) for k in sorted(set(g.tolist()))
        }
    return out


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--run", required=True)
    parser.add_argument("--dir", type=Path, help=f"default {RESULTS}")
    args = parser.parse_args(argv)

    from batch.spark import common

    directory = (args.dir or RESULTS) / args.run
    source = directory / "latency.parquet"
    if not source.exists():
        parser.error(f"{source} does not exist: run `make latency-table RUN={args.run}` first")
    shown = source.relative_to(ROOT) if source.is_relative_to(ROOT) else source
    doc = {"run": args.run, "source": str(shown), **fit(source), **common.provenance()}
    path = directory / "latency_fit.json"
    path.write_text(json.dumps(doc, indent=1) + "\n")
    print(
        json.dumps({k: doc[k] for k in ("n", "r2", "median_abs_err", "p95_abs_err", "signed_bias")})
    )
    print(f"-> {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
