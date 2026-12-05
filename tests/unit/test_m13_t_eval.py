"""M13 (D96): T's HI-Large evaluation joins one model's scores to the saved labels, and sets T next
to L and S read back from D94's record. No AWS, no data root."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from eval import m13_cross_eval as ev

pytestmark = pytest.mark.unit


def _write(dir_: Path, name: str, table: pa.Table) -> None:
    dir_.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, dir_ / name)


def _labels(dir_: Path, ids: list[int]) -> None:
    n = len(ids)
    _write(
        dir_,
        "part-0.parquet",
        pa.table(
            {
                "tx_id": pa.array(ids, pa.int64()),
                "y": pa.array([i % 2 for i in ids], pa.int8()),
                "split": pa.array(["train", "val", "test"] * (n // 3) + ["test"] * (n % 3)),
                "bank": pa.array(["A", "B"] * (n // 2) + ["A"] * (n % 2)),
                "event_ts_ms": pa.array([1_000 * i for i in ids], pa.int64()),
            }
        ),
    )


def test_join_orders_by_tx_id_and_maps_split_and_bank(tmp_path: Path) -> None:
    ids = list(range(9))
    _labels(tmp_path / "labels", ids)
    shuffled = ids[::-1]
    _write(
        tmp_path / "scores",
        "scores-host-00000.parquet",
        pa.table(
            {
                "tx_id": pa.array(shuffled, pa.int64()),
                "score_T": pa.array([i / 10 for i in shuffled], pa.float32()),
                "r5_alert": pa.array([i == 3 for i in shuffled]),
            }
        ),
    )
    (tmp_path / "scores" / "done-host.json").write_text("{}")  # the job's report is not read
    cols = ev.join(tmp_path / "scores", tmp_path / "labels")
    assert cols["score"].tolist() == pytest.approx([i / 10 for i in ids])
    assert cols["split"].tolist() == [0, 1, 2, 0, 1, 2, 0, 1, 2]
    assert cols["bank"].tolist() == [0, 1, 0, 1, 0, 1, 0, 1, 0]
    assert cols["r5"].tolist() == [i == 3 for i in ids]


def test_join_refuses_a_different_set_of_ids(tmp_path: Path) -> None:
    _labels(tmp_path / "labels", list(range(6)))
    _write(
        tmp_path / "scores",
        "scores-host-00000.parquet",
        pa.table(
            {
                "tx_id": pa.array([0, 1, 2, 3, 4, 99], pa.int64()),
                "score_T": pa.array(np.zeros(6, np.float32)),
                "r5_alert": pa.array([False] * 6),
            }
        ),
    )
    with pytest.raises(SystemExit):
        ev.join(tmp_path / "scores", tmp_path / "labels")


def _model(pr: float, f1: float) -> dict:
    part = {
        "pr_auc": pr,
        "model": {r: {"f1": f1, "precision": 0.5, "recall": 0.5} for r in ev.THRESHOLD_RULES},
    }
    return {"test_all": part, "test_without_tail": part, "all_scored_rows": {"pr_auc": pr}}


def test_side_by_side_gaps_are_t_minus_each_other_model() -> None:
    d94 = {"per_model": {"L": _model(0.60, 0.60), "S": _model(0.62, 0.62)}}
    out = ev.side_by_side(_model(0.70, 0.70), d94)
    assert out["gaps"]["T_minus_L"]["test_all"]["pr_auc"] == pytest.approx(0.10)
    assert out["gaps"]["T_minus_S"]["test_without_tail"]["T1_hi_medium_frozen"] == pytest.approx(
        0.08
    )
    assert out["gaps"]["T_minus_S"]["all_scored_rows_pr_auc"] == pytest.approx(0.08)
    assert out["values"]["test_all"]["L"]["pr_auc"] == 0.60
