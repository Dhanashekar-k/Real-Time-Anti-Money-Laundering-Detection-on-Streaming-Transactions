"""Pure scoring logic of the scorer service (M05): feature vectors in, `Score` records out.

No Kafka, no MLflow, no clock: the service loop passes the model, the thresholds and `now_ms`, so
the behaviour that matters (exact scores, candidate rule, SHAP top-k, spec check) is testable
without a broker. Scores are computed with `booster.inplace_predict` on a float32 matrix (NaN for
null); `test_scores_equal_the_offline_booster_exactly` shows they equal `booster.predict`.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np

TOP_K = 5
SPEC_MISMATCH = "SPEC_MISMATCH"


class SpecMismatch(RuntimeError):
    """A feature vector was built under another feature spec than the model's: never guessed."""


@dataclass(frozen=True)
class ModelBundle:
    booster: Any
    name: str
    version: str
    spec_version: int
    feature_names: list[str]
    best_iteration: int | None = None  # REQUIRED: the champion is evaluated on trees 0..best

    def __post_init__(self) -> None:
        # A booster trained with early stopping holds more trees than the model that was tuned and
        # evaluated; predicting with all of them serves an unevaluated model (found in review).
        if self.best_iteration is None or self.best_iteration < 0:
            raise ValueError(
                "best_iteration is required: the model is served on trees 0..best only"
            )

    @property
    def iteration_range(self) -> tuple[int, int]:
        assert self.best_iteration is not None
        return (0, self.best_iteration + 1)


def matrix(rows: Sequence[Mapping[str, Any]], n_features: int) -> np.ndarray:
    """float32 matrix of the rows' `values`, NaN for null; a wrong length is an error."""
    x = np.full((len(rows), n_features), np.nan, dtype=np.float32)
    for i, r in enumerate(rows):
        vals = r["values"]
        if len(vals) != n_features:
            raise ValueError(
                f"tx {r.get('tx_id')}: values has {len(vals)} entries, need {n_features}"
            )
        for j, v in enumerate(vals):
            if v is not None:
                x[i, j] = v
    return x


def pin_inference_threads(booster: Any, threads: int) -> None:
    """Make the booster predict with exactly `threads` threads (XGBoost's `nthread` parameter).

    The chaos runs compare scores EXACTLY with the golden run's (`ops/reconcile.py:compare`), which
    is only a fair test if the same rows give the same bits however the work is split. One thread
    removes the question; the default (all cores) is left alone everywhere else."""
    if threads < 1:
        raise ValueError(f"inference threads must be at least 1, got {threads}")
    booster.set_param({"nthread": threads})


def partition_by_spec(
    bundle: ModelBundle, rows: Sequence[dict[str, Any]]
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """(rows the model may score, rows built under another spec version)."""
    ok = [r for r in rows if r["spec_version"] == bundle.spec_version]
    bad = [r for r in rows if r["spec_version"] != bundle.spec_version]
    return ok, bad


def dlq_for_mismatch(
    row: Mapping[str, Any], bundle: ModelBundle, source_topic: str, partition: int, offset: int
) -> dict[str, Any]:
    """The `tx.dlq` record for a row the model must not score. The feature vector is not copied."""
    return {
        "raw": "",
        "error_code": SPEC_MISMATCH,
        "error_detail": (
            f"tx_id {row['tx_id']} has spec_version {row['spec_version']}, the model "
            f"{bundle.name} v{bundle.version} was trained on spec_version {bundle.spec_version}"
        ),
        "source_topic": source_topic,
        "partition": partition,
        "offset": offset,
        "mapping_version": "",
    }


def _num(v: float) -> float | None:
    return None if math.isnan(v) else float(v)


def score_batch(
    bundle: ModelBundle,
    rows: Sequence[dict[str, Any]],
    thresholds: Mapping[str, float],
    now_ms: int,
    recv_ms: int | None = None,
) -> list[dict[str, Any]]:
    """Score `rows` (all of the model's spec version) into `Score` records, in the same order.

    `recv_ms` is when the service's `consume()` call returned the batch (P2-B01, contracts/
    timestamps.md); it is stamped as `scorer_recv_ts_ms` and must not be after `now_ms`
    (`scored_ts_ms`). `None` (offline callers) stamps null.

    Candidates are the rows with `score >= min(bank thresholds)`; only they carry the feature values
    and the SHAP top-5. The alert service applies each bank's own threshold.
    """
    import xgboost as xgb

    if not thresholds:
        raise ValueError("no bank threshold: the candidate rule needs at least one")
    if recv_ms is not None and recv_ms > now_ms:
        raise ValueError(
            f"recv_ms {recv_ms} is after now_ms {now_ms}: a record cannot be scored first"
        )
    if not rows:
        return []
    ok, bad = partition_by_spec(bundle, rows)
    if bad:
        raise SpecMismatch(
            f"{len(bad)} row(s) with a spec_version other than {bundle.spec_version}"
        )
    n = len(bundle.feature_names)
    x = matrix(rows, n)
    scores = bundle.booster.inplace_predict(
        x, iteration_range=bundle.iteration_range, missing=np.nan, validate_features=False
    )
    low = min(thresholds.values())
    cand_idx = [i for i, s in enumerate(scores) if float(s) >= low]
    contribs = None
    if cand_idx:
        d = xgb.DMatrix(x[cand_idx], feature_names=bundle.feature_names, missing=np.nan)
        contribs = bundle.booster.predict(
            d, pred_contribs=True, iteration_range=bundle.iteration_range
        )  # (candidates, n + 1), bias last
    pos = {i: k for k, i in enumerate(cand_idx)}

    out = []
    for i, r in enumerate(rows):
        is_cand = i in pos
        values: list[float | None] = []
        top: list[dict[str, Any]] = []
        if is_cand:
            c = contribs[pos[i]][:n]
            order = sorted(range(n), key=lambda j: -abs(float(c[j])))[:TOP_K]  # stable on ties
            values = [None if v is None else float(v) for v in r["values"]]
            top = [
                {
                    "feature": bundle.feature_names[j],
                    "value": None if r["values"][j] is None else float(r["values"][j]),
                    "contribution": float(c[j]),
                }
                for j in order
            ]
        out.append(
            {
                "tx_id": r["tx_id"],
                "bank_id": r["bank_id"],
                "event_ts_ms": r["event_ts_ms"],
                "sender_key": r["sender_key"],
                "receiver_key": r["receiver_key"],
                "amount_paid_usd_cents": r["amount_paid_usd_cents"],
                "score": float(scores[i]),
                "model_name": bundle.name,
                "model_version": bundle.version,
                "spec_version": bundle.spec_version,
                "is_candidate": is_cand,
                "values": values,
                "top_contribs": top,
                "replay_emit_ts_ms": r.get("replay_emit_ts_ms"),
                "connector_ts_ms": r["connector_ts_ms"],
                "features_ts_ms": r["features_ts_ms"],
                "scorer_recv_ts_ms": recv_ms,
                "scored_ts_ms": now_ms,
            }
        )
    del ok
    return out
