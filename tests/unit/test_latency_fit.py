"""ops/latency_fit.py on synthetic latency tables with a known R² (P2-B01.6).

The measured wait is `features_ts_ms - connector_ts_ms`; the model's prediction is a column. The
error is `predicted - measured` (positive = the model over-predicts). R² is
`1 - SS_res / SS_tot` against the mean of the measured values, so it can be negative.
"""

from pathlib import Path
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ops import latency_fit as lf
from ops.latency_table import COLUMNS

pytestmark = pytest.mark.unit


def table(
    path: Path,
    measured: list[int],
    predicted: list[float | None],
    recv_gap: list[int] | None = None,
    score_gap: list[int] | None = None,
    partitions: list[int] | None = None,
) -> Path:
    n = len(measured)
    cols: dict[str, Any] = {c: [None] * n for c in COLUMNS}
    cols["tx_id"] = list(range(n))
    cols["src_partition"] = partitions or [0] * n
    cols["src_offset"] = list(range(n))
    cols["connector_ts_ms"] = [1_000] * n
    cols["features_ts_ms"] = [1_000 + m for m in measured]
    if recv_gap is not None:
        cols["scorer_recv_ts_ms"] = [1_000 + m + g for m, g in zip(measured, recv_gap, strict=True)]
        if score_gap is not None:
            cols["scored_ts_ms"] = [
                r + g for r, g in zip(cols["scorer_recv_ts_ms"], score_gap, strict=True)
            ]
    cols["predicted_watermark_wait_ms"] = predicted
    schema = pa.schema(
        [(c, pa.float64() if c.startswith("predicted") else pa.int64()) for c in COLUMNS]
    )
    pq.write_table(pa.table(cols, schema=schema), path)
    return path


def test_a_known_r2_is_reproduced(tmp_path: Path) -> None:
    n, d = 1000, 100.0
    measured = list(range(n))
    predicted = [m + (d if i % 2 else -d) for i, m in enumerate(measured)]
    got = lf.fit(table(tmp_path / "l.parquet", measured, predicted))
    var = (n * n - 1) / 12  # the variance of 0..n-1
    assert got["r2"] == pytest.approx(1 - d * d / var)
    assert got["n"] == n
    assert got["median_abs_err"] == pytest.approx(d)
    assert got["p95_abs_err"] == pytest.approx(d)
    assert got["signed_bias"] == pytest.approx(0.0)


def test_a_constant_over_prediction_is_a_positive_bias(tmp_path: Path) -> None:
    n = 400
    measured = list(range(n))
    got = lf.fit(table(tmp_path / "l.parquet", measured, [m + 50.0 for m in measured]))
    assert got["signed_bias"] == pytest.approx(50.0)
    assert got["median_abs_err"] == pytest.approx(50.0)
    assert got["r2"] == pytest.approx(1 - 2500 / ((n * n - 1) / 12))


def test_a_perfect_model_has_r2_one_and_no_error(tmp_path: Path) -> None:
    measured = list(range(0, 5000, 5))
    got = lf.fit(table(tmp_path / "l.parquet", measured, [float(m) for m in measured]))
    assert got["r2"] == pytest.approx(1.0)
    assert got["median_abs_err"] == 0 and got["p95_abs_err"] == 0 and got["signed_bias"] == 0


def test_a_model_worse_than_the_mean_has_negative_r2(tmp_path: Path) -> None:
    measured = list(range(100))
    got = lf.fit(table(tmp_path / "l.parquet", measured, [float(99 - m) for m in measured]))
    assert got["r2"] < 0


def test_p95_is_the_95th_percentile_of_the_absolute_error(tmp_path: Path) -> None:
    measured = [100] * 100
    predicted = [100.0 + e for e in range(100)]  # errors 0..99
    got = lf.fit(table(tmp_path / "l.parquet", measured, predicted))
    assert got["p95_abs_err"] == pytest.approx(float(np.percentile(np.arange(100), 95)))
    assert got["median_abs_err"] == pytest.approx(49.5)


def test_rows_without_a_prediction_are_counted_not_fitted(tmp_path: Path) -> None:
    measured = [10, 20, 30, 40]
    got = lf.fit(table(tmp_path / "l.parquet", measured, [10.0, 20.0, None, None]))
    assert got["n"] == 2
    assert got["n_without_prediction"] == 2


def test_a_table_with_no_prediction_at_all_gives_no_fit_not_a_zero(tmp_path: Path) -> None:
    got = lf.fit(table(tmp_path / "l.parquet", [1, 2, 3], [None, None, None]))
    assert got["n"] == 0
    assert got["r2"] is None and got["median_abs_err"] is None and got["signed_bias"] is None


def test_a_constant_measured_wait_has_no_r2(tmp_path: Path) -> None:
    got = lf.fit(table(tmp_path / "l.parquet", [5] * 10, [5.0] * 10))
    assert got["r2"] is None  # SS_tot is 0: R² is undefined, not 1 and not 0
    assert got["median_abs_err"] == 0


def test_the_relative_error_is_per_row_against_the_prediction(tmp_path: Path) -> None:
    measured = [90, 190]
    got = lf.fit(table(tmp_path / "l.parquet", measured, [100.0, 200.0]))
    assert got["median_abs_rel_err"] == pytest.approx(np.median([10 / 100, 10 / 200]))


def test_the_commit_wait_and_scoring_gaps_are_reported_as_distributions(tmp_path: Path) -> None:
    n = 200
    got = lf.fit(
        table(
            tmp_path / "l.parquet",
            list(range(n)),
            [float(m) for m in range(n)],
            recv_gap=list(range(1, n + 1)),
            score_gap=[3] * n,
        )  # fmt: skip
    )
    commit = got["scorer_recv_minus_features"]
    assert commit["n"] == n and commit["min"] == 1 and commit["max"] == n
    assert commit["p50"] == pytest.approx(np.percentile(np.arange(1, n + 1), 50))
    scoring = got["scored_minus_scorer_recv"]
    assert scoring["n"] == n and scoring["p50"] == 3 and scoring["p99"] == 3


def test_a_negative_gap_is_counted_it_is_clock_skew_or_a_bug(tmp_path: Path) -> None:
    got = lf.fit(
        table(
            tmp_path / "l.parquet",
            [10, 10, 10],
            [10.0] * 3,
            recv_gap=[5, -2, 5],
            score_gap=[1, 1, 1],
        )  # fmt: skip
    )
    assert got["scorer_recv_minus_features"]["n_negative"] == 1


def test_records_scored_before_the_new_stamp_existed_are_left_out_of_the_gaps(
    tmp_path: Path,
) -> None:
    got = lf.fit(table(tmp_path / "l.parquet", [10, 20], [10.0, 20.0]))  # no recv, no scored
    assert got["scorer_recv_minus_features"]["n"] == 0
    assert got["scored_minus_scorer_recv"]["n"] == 0


def test_the_signed_bias_is_reported_per_source_partition(tmp_path: Path) -> None:
    measured = [100, 100, 100, 100]
    predicted = [110.0, 110.0, 80.0, 80.0]
    got = lf.fit(table(tmp_path / "l.parquet", measured, predicted, partitions=[0, 0, 1, 1]))
    assert got["signed_bias_by_partition"] == {"0": pytest.approx(10.0), "1": pytest.approx(-20.0)}
