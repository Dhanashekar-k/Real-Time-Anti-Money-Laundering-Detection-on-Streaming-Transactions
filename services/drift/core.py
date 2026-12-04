"""Drift monitor core: binning, PSI, per-day accumulation and the alert rules. Pure (numpy only).

The baseline is `baseline_dist.json` of the SERVING model version (`ml/drift_baseline.py` builds it
at training): per feature the decile edges of the training window, the share of rows per bin and the
null share (its own bin); for the score the deciles of the validation scores. Binning is the one the
baseline used: bin 0 is x <= edges[0], bin i is edges[i-1] < x <= edges[i], the last bin is
x > edges[-1] (`np.searchsorted(side="left")`; a test pins it to `ml.drift_baseline.bin_index`).

    PSI = sum_i (actual_i - expected_i) * ln(actual_i / expected_i), proportions floored at 1e-4

Thresholds 0.1 (watch) and 0.25 (act) are the industry rule of thumb, not a statistical test.

The baseline is global (not per bank), so a bank's PSI is that bank's day against the all-bank
training distribution; whether that false-alarms is what the unshifted run measures.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import numpy as np

PSI_FLOOR = 1e-4
WATCH = 0.1
ACT = 0.25
FEATURES_OVER_ACT = 3  # a drift alert when this many features exceed ACT
# Alerts per 1,000 transactions: the reference band drawn on the dashboard (baseline * (1 +- band))
# and flagged as `alerts_rate_outside_band` in the day file. It is an OPERATIONAL gauge, not a drift
# rule (D86 update 2): it fired on training-window days, so it follows the day's laundering
# prevalence and volume, not the feature or score distribution.
ALERTS_BAND = 0.5
MIN_RECORDS = 10_000  # a bank-day with fewer records (in either topic) is not judged
DAY_MS = 86_400_000
# Features whose PSI over ONE event-time day says nothing about drift. Their PSI is still computed
# and written (`feature_psi_excluded`), but they are not exported as gauges, not counted in
# `features_over_*`, not in `top_features` and not in the rules. `day_of_week` is a single value
# inside a day, so against a multi-day baseline its PSI is about ln(1 / 1e-4) for any day at all
# (measured in the first smoke run: 8.3 on a Wednesday against a Friday-to-Tuesday baseline).
EXCLUDED_FEATURES = {
    "day_of_week": "one value within a day: its daily PSI against a multi-day baseline is constant",
}


def day_of(event_ts_ms: int) -> str:
    return datetime.fromtimestamp(event_ts_ms / 1000, UTC).strftime("%Y-%m-%d")


def day_end_ms(day: str) -> int:
    return int(datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=UTC).timestamp() * 1000) + DAY_MS


def psi(expected: Sequence[float], actual: Sequence[float], floor: float = PSI_FLOOR) -> float:
    """Population stability index over aligned bins; every proportion is floored at `floor`."""
    if len(expected) != len(actual):
        raise ValueError(f"{len(expected)} expected bins, {len(actual)} actual")
    total = 0.0
    for e, a in zip(expected, actual, strict=True):
        e, a = max(e, floor), max(a, floor)
        total += (a - e) * math.log(a / e)
    return total


def feature_bins(edges: Sequence[float], column: np.ndarray) -> np.ndarray:
    """Counts per bin of one feature column, nulls (NaN) in one extra last bin: len(edges) + 2."""
    e = np.asarray(edges, dtype=float)
    null = np.isnan(column)
    counts = np.bincount(
        np.searchsorted(e, column[~null], side="left"), minlength=len(e) + 1
    ).astype(np.int64)
    return np.append(counts, int(null.sum()))


def expected_feature_bins(entry: Mapping[str, Any]) -> list[float]:
    return [*entry["props"], entry["null_prop"]]


@dataclass
class Baseline:
    model_version: str
    names: list[str]
    features: dict[str, Mapping[str, Any]]
    score_edges: list[float]
    score_props: list[float]
    alerts_per_day: dict[str, float]  # bank_id ("A") -> expected alerts per day (reported only)
    source: str = ""
    alerts_source: str = ""
    # bank_id -> expected alerts per 1,000 scored transactions: what rule 3 judges. Empty = no rule.
    alert_rate_per_1k: dict[str, float] = field(default_factory=dict)
    alert_rate_source: str = "none: no baseline rate loaded, the alerts rule is off"

    @classmethod
    def from_json(
        cls, doc: Mapping[str, Any], source: str = "", names: Sequence[str] | None = None
    ) -> Baseline:
        """`names`: the feature order of the spec (`features/feature_names_v<n>.txt`). The JSON's
        own key order is alphabetical (it is written sorted), NOT the order of a feature vector."""
        names = list(names) if names is not None else list(doc["features"])
        if set(names) != set(doc["features"]) or len(names) != len(doc["features"]):
            raise ValueError("baseline features and the spec's feature names differ")
        banks = {
            k.removeprefix("bank_").upper(): float(v) for k, v in doc["alerts_per_day"].items()
        }
        return cls(
            model_version=str(doc["model_version"]),
            names=names,
            features=dict(doc["features"]),
            score_edges=list(doc["score"]["edges"]),
            score_props=list(doc["score"]["props"]),
            alerts_per_day=banks,
            source=source,
            alerts_source="baseline_dist.json alerts_per_day (validation, budget mode)",
        )


@dataclass
class BankDay:
    """One bank's counts for one event-time day."""

    n_features: int = 0
    n_scores: int = 0
    feature_counts: dict[str, np.ndarray] = field(default_factory=dict)
    score_counts: np.ndarray | None = None
    alerts: int | None = None  # scores at or above the bank's threshold; None: no threshold known
    versions: dict[str, int] = field(default_factory=dict)

    def add_features(self, baseline: Baseline, matrix: np.ndarray) -> None:
        """`matrix`: rows x len(baseline.names), NaN for null."""
        self.n_features += matrix.shape[0]
        for j, name in enumerate(baseline.names):
            c = feature_bins(baseline.features[name]["edges"], matrix[:, j])
            prev = self.feature_counts.get(name)
            self.feature_counts[name] = c if prev is None else prev + c

    def add_scores(
        self,
        baseline: Baseline,
        scores: np.ndarray,
        versions: Sequence[str],
        threshold: float | None,
    ) -> None:
        self.n_scores += len(scores)
        c = np.bincount(
            np.searchsorted(np.asarray(baseline.score_edges), scores, side="left"),
            minlength=len(baseline.score_edges) + 1,
        ).astype(np.int64)
        self.score_counts = c if self.score_counts is None else self.score_counts + c
        for v in versions:
            self.versions[v] = self.versions.get(v, 0) + 1
        if threshold is not None:
            self.alerts = (self.alerts or 0) + int((scores >= threshold).sum())


def proportions(counts: np.ndarray) -> list[float]:
    total = int(counts.sum())
    return [float(c) / total for c in counts] if total else [0.0] * len(counts)


def bank_report(
    baseline: Baseline,
    bank: str,
    d: BankDay,
    min_rows: int = MIN_RECORDS,
    excluded: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """PSI of one bank-day, the features over ACT, and the alert rate (a gauge) against baseline.

    A bank-day is `judged` only with at least `min_rows` records in BOTH topics: a thin day's PSI
    and alert rate are noise, so no rule is evaluated on it. `excluded` (feature -> reason) leaves
    features out of the rules, the `features_over_*` counts, `top_features` and the gauges; their
    PSI is still computed and written as `feature_psi_excluded`.
    """
    excluded = EXCLUDED_FEATURES if excluded is None else excluded
    judged = d.n_features >= min_rows and d.n_scores >= min_rows
    out: dict[str, Any] = {
        "rows_features": d.n_features,
        "rows_scores": d.n_scores,
        "judged": judged,
        "model_versions": dict(d.versions),
        "alerts": d.alerts,
        "alerts_baseline_per_day": baseline.alerts_per_day.get(bank),
    }
    rate = None if d.alerts is None or not d.n_scores else 1000.0 * d.alerts / d.n_scores
    base_rate = baseline.alert_rate_per_1k.get(bank)
    out["alerts_per_1k"] = rate
    out["alerts_per_1k_baseline"] = base_rate
    out["alerts_rate_ratio"] = None if rate is None or not base_rate else rate / base_rate
    ratio = out["alerts_rate_ratio"]
    out["alerts_rate_outside_band"] = (
        None if ratio is None else not (1 - ALERTS_BAND <= ratio <= 1 + ALERTS_BAND)
    )  # informational: no rule reads it
    if judged and d.score_counts is not None:
        out["score_psi"] = psi(baseline.score_props, proportions(d.score_counts))
        every = {
            n: psi(expected_feature_bins(baseline.features[n]), proportions(d.feature_counts[n]))
            for n in baseline.names
            if n in d.feature_counts
        }
        fpsi = {n: v for n, v in every.items() if n not in excluded}
        out["feature_psi"] = fpsi
        out["feature_psi_excluded"] = {n: v for n, v in every.items() if n in excluded}
        out["features_over_watch"] = sum(v > WATCH for v in fpsi.values())
        out["features_over_act"] = sum(v > ACT for v in fpsi.values())
        out["top_features"] = [
            {"feature": n, "psi": v} for n, v in sorted(fpsi.items(), key=lambda kv: -kv[1])[:10]
        ]
    return out


def alert_reasons(report: Mapping[str, Any]) -> list[str]:
    """The drift rules (M08, D86 update 2): score PSI > 0.25, or >= 3 retained features > 0.25.

    Only a `judged` bank-day is evaluated (>= 10,000 records in both topics). The alert rate
    (alerts per 1,000 transactions) is NOT a rule: it is reported in the day file and exported as
    a gauge, and nothing here reads it.
    """
    reasons: list[str] = []
    if not report.get("judged"):
        return reasons
    if report["score_psi"] > ACT:
        reasons.append(f"score_psi {report['score_psi']:.3f} > {ACT}")
    if report["features_over_act"] >= FEATURES_OVER_ACT:
        reasons.append(f"{report['features_over_act']} features with PSI > {ACT}")
    return reasons
