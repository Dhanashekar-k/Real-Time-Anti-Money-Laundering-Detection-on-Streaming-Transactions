"""ops/reconcile_runs.py: the run-vs-run diff of scores and alerts by tx_id."""

from pathlib import Path

import pandas as pd
import pytest

from ops import reconcile_runs as rr

pytestmark = pytest.mark.unit


def run(scores: dict[int, float], alerts: list[int]):
    return (
        pd.DataFrame({"tx_id": list(scores), "score": list(scores.values())}),
        pd.DataFrame({"tx_id": alerts}),
    )


def test_identical_runs_are_equal() -> None:
    a = run({1: 0.1, 2: 0.9, 3: 0.5}, [2])
    assert rr.diff_runs(a, run({3: 0.5, 1: 0.1, 2: 0.9}, [2]))["equal"] is True


def test_every_kind_of_difference_is_reported() -> None:
    a = run({1: 0.1, 2: 0.9, 3: 0.5}, [2])
    b = run({1: 0.1, 2: 0.7, 4: 0.5}, [4])
    out = rr.diff_runs(a, b)
    assert out["equal"] is False
    assert out["scored_only_in_a"]["first"] == [3] and out["scored_only_in_b"]["first"] == [4]
    assert out["score_differs"]["count"] == 1 and out["score_differs"]["first"][0]["tx_id"] == 2
    assert out["alert_only_in_a"]["first"] == [2] and out["alert_only_in_b"]["first"] == [4]


def test_tolerance_and_duplicates() -> None:
    a = run({1: 0.5}, [])
    assert rr.diff_runs(a, run({1: 0.5000001}, []), tolerance=1e-3)["equal"] is True
    assert rr.diff_runs(a, run({1: 0.5000001}, []))["equal"] is False
    twice = (pd.DataFrame({"tx_id": [1, 1], "score": [0.5, 0.5]}), pd.DataFrame({"tx_id": []}))
    twice[1]["tx_id"] = twice[1]["tx_id"].astype("int64")
    assert rr.diff_runs(a, twice)["duplicate_tx_ids"]["scores_b"] == 1  # a double score is a diff
    assert rr.diff_runs(a, twice)["equal"] is False


def test_main_reads_directories_and_exits_nonzero_on_a_difference(tmp_path: Path) -> None:
    for name, scores in (("a", {1: 0.1, 2: 0.2}), ("b", {1: 0.1, 2: 0.3})):
        d = tmp_path / name
        d.mkdir()
        pd.DataFrame({"tx_id": list(scores), "score": list(scores.values())}).to_csv(
            d / "scores.csv", index=False
        )
        pd.DataFrame({"tx_id": [2], "extra": ["x"]}).to_csv(d / "alerts.csv", index=False)
    out = tmp_path / "r.json"
    assert rr.main([str(tmp_path / "a"), str(tmp_path / "b"), "--out", str(out)]) == 1
    assert rr.main([str(tmp_path / "a"), str(tmp_path / "a")]) == 0
    assert out.is_file()
