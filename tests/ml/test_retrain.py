"""ml/retrain.py: the challenger, built from a stored training set (M07 step 4)."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from batch.spark import build_training_set as bts
from eval import holdout_gate
from ml import data, retrain, train
from tests.ml.test_data import NAMES, _tables, _write

pytestmark = pytest.mark.unit


def _xy(n: int, seed: int, features: int = 8) -> tuple[np.ndarray, np.ndarray]:
    rng = np.random.default_rng(seed)
    x = rng.normal(size=(n, features)).astype(np.float32)
    x[rng.random((n, features)) < 0.03] = np.nan
    logit = np.nan_to_num(2 * x[:, 0] - x[:, 1] + x[:, 2] * x[:, 3]) - 2.5
    return x, (rng.random(n) < 1 / (1 + np.exp(-logit))).astype(np.int8)


def test_retrain_with_no_new_rows_reproduces_champion() -> None:
    """The control for the whole loop: same rows, same recipe, same trees, same scores.

    The champion is trained as `ml.train` does it (iterator, early stopping on validation); the
    challenger has no validation set and a fixed number of rounds, best_iteration + 1.
    """
    names = [f"f{i}" for i in range(8)]
    x, y = _xy(20_000, 0)
    xv, yv = _xy(5_000, 1)
    dtrain, dval = train.make_matrices_from_iterators(x, y, xv, yv, names, batch_rows=3_000)
    champion = train.fit_one(dtrain, dval, yv, "unweighted", 0, 1.0, max_rounds=400)
    best = champion.result.best_iteration
    assert best + 1 < champion.booster.num_boosted_rounds()  # early stopping left extra trees

    recipe = retrain.Recipe("unweighted", 0, best + 1)
    again = retrain.fit_challenger(x, y, names, recipe, batch_rows=3_000)
    assert again.num_boosted_rounds() == best + 1
    assert again.best_iteration == best  # the scorer refuses a model without it
    got = again.inplace_predict(xv, iteration_range=(0, best + 1))
    want = champion.booster.inplace_predict(xv, iteration_range=(0, best + 1))
    assert np.array_equal(got, want)


def test_the_recipe_comes_from_the_champions_training_record() -> None:
    doc = {"selection": {"variant": "unweighted", "champion": {"seed": 0, "best_iteration": 169}}}
    assert retrain.recipe_from(doc) == retrain.Recipe("unweighted", 0, 170)


def test_the_examples_matrix_is_in_tx_id_order_with_the_builds_labels(tmp_path: Path) -> None:
    raw, feats, pat = _tables()
    _write(tmp_path, "features_tx", feats, [feats.iloc[::-1]])
    rows = pd.DataFrame({"tx_id": [9, 2, 5], "y": [1, 0, 1]})
    m = data.read_examples_matrix(
        "hi_small", rows, warehouse=tmp_path, spill_to=tmp_path / "spill.npy", batch_rows=2
    )
    assert m.meta["tx_id"].tolist() == [2, 5, 9]
    assert m.meta["y"].tolist() == [0, 1, 1]
    want = feats.set_index("tx_id").loc[[2, 5, 9], NAMES].astype("float32").to_numpy()
    assert np.array_equal(m.x[0:3], want, equal_nan=True)
    m.close()


def test_a_labelled_row_without_features_is_an_error(tmp_path: Path) -> None:
    _, feats, _ = _tables()
    _write(tmp_path, "features_tx", feats, [feats])
    rows = pd.DataFrame({"tx_id": [2, 999], "y": [0, 1]})
    with pytest.raises(ValueError, match="features"):
        data.read_examples_matrix("hi_small", rows, warehouse=tmp_path)


def _rows() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "tx_id": [1, 2],
            "event_ts_ms": [10, 20],
            "y": np.array([0, 1], dtype="int32"),
            "label_source": ["ground_truth", "analyst_decision"],
        }
    )


def test_a_loaded_build_must_match_what_the_builder_recorded() -> None:
    rows = _rows()
    doc = {"rows": 2, "content_sha256": bts.content_hash(rows)}
    retrain.check_build(rows, doc)
    with pytest.raises(RuntimeError, match="rows"):
        retrain.check_build(rows.iloc[:1], doc)
    changed = rows.assign(y=np.array([1, 1], dtype="int32"))
    with pytest.raises(RuntimeError, match="content"):
        retrain.check_build(changed, doc)


def test_a_build_with_test_period_truth_needs_the_gate(tmp_path: Path, monkeypatch) -> None:
    doc = {"build_id": "b1", "test_period_ground_truth_rows": 5}
    with pytest.raises(PermissionError):
        retrain.record_test_labels(doc, None)
    monkeypatch.setattr(holdout_gate, "_is_dirty", lambda: False)
    access = holdout_gate.open_access(
        "ml.retrain", "hi_small", "unit test", final=True, results_root=tmp_path
    )
    with pytest.warns(UserWarning):
        retrain.record_test_labels(doc, access)
    assert "build b1" in access.lines[0] and "test_rows=5" in access.lines[0]


def test_a_build_without_test_period_truth_needs_no_access() -> None:
    retrain.record_test_labels({"build_id": "b0", "test_period_ground_truth_rows": 0}, None)


def test_retraining_is_refused_if_the_feature_table_changed_since_the_champion() -> None:
    champion_doc = {"data": {"features_tx_snapshot_id": 11}}
    retrain.check_features_unchanged(champion_doc, 11)
    with pytest.raises(RuntimeError, match="features_tx"):
        retrain.check_features_unchanged(champion_doc, 12)


def test_label_statistics_become_registry_tags() -> None:
    doc = {
        "build_id": "b1", "config": {"as_of": "2022-09-08", "label_delay_days": 2},
        "rows": 10, "positives": 3,
        "by_source": {"ground_truth": {"rows": 10, "positives": 3}},
        "test_period_ground_truth_rows": 0,
    }  # fmt: skip
    tags = retrain.build_tags(doc)
    assert tags["as_of"] == "2022-09-08" and tags["build_id"] == "b1"
    assert tags["rows_ground_truth"] == "10" and tags["rows_analyst_decision"] == "0"
    assert tags["positives_analyst_decision"] == "0"
