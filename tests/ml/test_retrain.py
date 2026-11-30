"""ml/retrain.py: the challenger, built from a stored training set (M07 step 4)."""

from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import xgboost as xgb

from batch.spark import build_training_set as bts
from eval import holdout_gate
from ml import data, promote, retrain, train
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


def test_the_five_members_differ_in_their_seed_only_and_seed_0_is_the_usual_challenger() -> None:
    """Rule 2 (D73): the registered member is exactly what a single-seed retrain would have made."""
    names = [f"f{i}" for i in range(8)]
    x, y = _xy(6_000, 0)
    xv, _ = _xy(1_000, 1)
    recipe = retrain.Recipe("unweighted", 0, 20)
    members = retrain.fit_gate_seeds(x, y, names, recipe, batch_rows=2_000)
    assert list(members) == [0, 1, 2, 3, 4]
    scores = [b.inplace_predict(xv) for b in members.values()]
    assert len({s.tobytes() for s in scores}) == 5  # the seed does something
    alone = retrain.fit_challenger(x, y, names, recipe, batch_rows=2_000)
    assert np.array_equal(scores[0], alone.inplace_predict(xv))
    assert {b.best_iteration for b in members.values()} == {19}


def test_a_saved_member_loads_with_its_trees_names_and_best_iteration(tmp_path: Path) -> None:
    names = [f"f{i}" for i in range(8)]
    x, y = _xy(3_000, 0)
    members = retrain.fit_gate_seeds(x, y, names, retrain.Recipe("unweighted", 0, 10))
    record = retrain.save_gate_members(members, 0, tmp_path)
    assert [m["seed"] for m in record["members"]] == [0, 1, 2, 3, 4]
    assert record["members"][0]["artifact"] is None  # the registered model itself
    for member in record["members"][1:]:
        path = tmp_path / Path(member["artifact"]).name
        promote.check_member_file(path, member["sha256"])
        loaded = xgb.Booster(model_file=str(path))
        assert loaded.feature_names == names and loaded.best_iteration == 9
        assert np.array_equal(loaded.inplace_predict(x), members[member["seed"]].inplace_predict(x))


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


T1, T2, BURN = 1_000, 2_000, 100


def _rows(ts=(500, 600), y=(0, 1), source=("ground_truth", "analyst_decision")) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "tx_id": range(1, len(ts) + 1),
            "event_ts_ms": ts,
            "y": np.array(y, dtype="int32"),
            "label_source": source,
        }
    )


def _check(rows: pd.DataFrame, doc: dict) -> None:
    retrain.check_build(rows, doc, gate_lo_ms=T1, gate_hi_ms=T2, burn_in_end_ms=BURN)


def _doc(rows: pd.DataFrame) -> dict:
    return {"rows": len(rows), "content_sha256": bts.content_hash(rows)}


def test_a_loaded_build_must_match_what_the_builder_recorded() -> None:
    rows = _rows()
    doc = _doc(rows)
    _check(rows, doc)
    with pytest.raises(RuntimeError, match="rows"):
        _check(rows.iloc[:1], doc)
    changed = rows.assign(y=np.array([1, 1], dtype="int32"))
    with pytest.raises(RuntimeError, match="content"):
        _check(changed, doc)


@pytest.mark.parametrize("ts", [(500, T1), (500, T2 - 1), (500, BURN - 1)])
def test_a_build_holding_a_gate_window_or_burn_in_row_is_refused(ts: tuple) -> None:
    """Checked again where it matters: a stale split.json or a hand-made build must not train."""
    rows = _rows(ts=ts)
    with pytest.raises(RuntimeError, match="gate window|burn-in"):
        _check(rows, _doc(rows))


@pytest.fixture()
def stored_build(monkeypatch, tmp_path: Path):
    """One ground-truth row is a test-period row; the fixture records which columns were read."""
    rows = _rows(ts=(500, T2 + 5, T2 + 9), y=(0, 1, 1),
                 source=("ground_truth", "ground_truth", "analyst_decision"))  # fmt: skip
    reads: list[tuple[str, ...]] = []

    def scan(ds: str, build_id: str, columns) -> pd.DataFrame:
        reads.append(tuple(columns))
        return rows[list(columns)].iloc[::-1].reset_index(drop=True)

    monkeypatch.setattr(retrain, "_scan_build", scan)
    monkeypatch.setattr(retrain, "_test_start_ms", lambda ds: T2)
    monkeypatch.setattr(holdout_gate, "_is_dirty", lambda: False)
    monkeypatch.setattr(holdout_gate, "LOG_ROOT", tmp_path)
    return rows, reads


def test_the_loader_itself_refuses_test_labels_without_access(stored_build) -> None:
    """Whoever calls it: it looks at the stored rows, not at what a caller says about them."""
    _, reads = stored_build
    with pytest.raises(PermissionError):
        retrain.load_build("hi_small", "b1")
    assert reads and all("y" not in columns for columns in reads)  # no label was read


def test_with_access_the_loader_logs_before_it_reads_a_label(stored_build) -> None:
    rows, reads = stored_build
    access = holdout_gate.open_access("ml.retrain", "hi_small", "unit test", final=True)
    with pytest.warns(UserWarning):
        got = retrain.load_build("hi_small", "b1", access=access)
    assert "build b1" in access.lines[0] and "test_rows=1" in access.lines[0]
    assert got["tx_id"].tolist() == rows["tx_id"].tolist()  # back in tx_id order
    assert "y" not in reads[0] and "y" in reads[-1]


def test_decisions_on_test_period_alerts_are_not_ground_truth(stored_build, monkeypatch) -> None:
    only = _rows(ts=(500, T2 + 9))
    monkeypatch.setattr(retrain, "_scan_build", lambda d, b, c: only[list(c)])
    assert len(retrain.load_build("hi_small", "b2")) == 2  # no access needed


# --- the versions a challenger records (gate check 3) ---------------------------------------------


class _Spec:
    def __init__(self, spec: int, fx: int) -> None:
        self.spec_version, self.fx_version_required = spec, fx


def _features(spec: int, fx: int) -> dict:
    return {"config": {"spec_version": spec, "fx_version_required": fx}}


def test_a_challenger_records_the_codes_versions_not_the_champions() -> None:
    """Copying the champion's record made gate check 3 compare a value with itself."""
    assert retrain.versions_for_run(_Spec(2, 3), _features(2, 3)) == (2, 3)
    import inspect

    assert "champion_doc" not in inspect.signature(retrain.versions_for_run).parameters


@pytest.mark.parametrize("built", [(1, 3), (2, 2)])
def test_features_built_with_other_versions_than_the_code_are_refused(built: tuple) -> None:
    with pytest.raises(RuntimeError, match="rebuild"):
        retrain.versions_for_run(_Spec(2, 3), _features(*built))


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
        "test_period_ground_truth_rows": 0, "content_sha256": "abc",
    }  # fmt: skip
    tags = retrain.build_tags(doc)
    assert tags["content_sha256"] == "abc"
    assert tags["as_of"] == "2022-09-08" and tags["build_id"] == "b1"
    assert tags["rows_ground_truth"] == "10" and tags["rows_analyst_decision"] == "0"
    assert tags["positives_analyst_decision"] == "0"
