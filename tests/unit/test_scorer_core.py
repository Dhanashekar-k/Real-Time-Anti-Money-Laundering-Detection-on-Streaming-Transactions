"""services/scorer/core.py: from feature vectors to Score records (M05 step 1).

A small real XGBoost model is trained in the test, so what is checked is XGBoost's behaviour with
the scorer's matrix, not a stand-in: the scorer must give exactly the scores `booster.predict`
gives, mark candidates by the lowest bank threshold, and attach features and SHAP contributions to
candidates only.
"""

import json
from pathlib import Path

import fastavro
import numpy as np
import pytest
import xgboost as xgb

from services.scorer import core

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
NAMES = [f"f{i}" for i in range(7)]
SCORE_SCHEMA = fastavro.parse_schema(json.loads((ROOT / "contracts" / "score.avsc").read_text()))


@pytest.fixture(scope="module")
def bundle() -> core.ModelBundle:
    """An EARLY-STOPPED booster (more trees than its best iteration), like the champions."""
    rng = np.random.default_rng(0)
    x = rng.normal(size=(1500, len(NAMES))).astype(np.float32)
    x[rng.random(x.shape) < 0.1] = np.nan
    noise = rng.normal(size=1500) * 1.5
    y = ((np.nan_to_num(x[:, 0]) + np.nan_to_num(x[:, 1]) * 0.7 + noise) > 0.8).astype(int)
    d = xgb.DMatrix(x[:1000], label=y[:1000], feature_names=NAMES, missing=np.nan)
    dv = xgb.DMatrix(x[1000:], label=y[1000:], feature_names=NAMES, missing=np.nan)
    booster = xgb.train(
        {"objective": "binary:logistic", "max_depth": 5, "eta": 0.5, "seed": 0,
         "eval_metric": "aucpr"},
        d, 300, evals=[(dv, "val")], early_stopping_rounds=5, verbose_eval=False,
    )  # fmt: skip
    assert booster.best_iteration + 1 < booster.num_boosted_rounds()  # the case under test
    return core.ModelBundle(
        booster=booster, name="aml-xgb", version="3", spec_version=1, feature_names=NAMES,
        best_iteration=int(booster.best_iteration),
    )  # fmt: skip


def rows(n: int, seed: int = 1, spec_version: int = 1, banks=("A", "B")) -> list[dict]:
    rng = np.random.default_rng(seed)
    out = []
    for i in range(n):
        vals = [None if rng.random() < 0.1 else float(rng.normal()) for _ in NAMES]
        out.append(
            {
                "tx_id": 1000 + i,
                "bank_id": banks[i % len(banks)],
                "event_ts_ms": 1_661_990_400_000 + i * 60_000,
                "sender_key": f"{banks[i % len(banks)]}:S{i}",
                "receiver_key": f"{banks[i % len(banks)]}:R{i}",
                "amount_paid_usd_cents": 12345 + i,
                "spec_version": spec_version,
                "values": vals,
                "replay_emit_ts_ms": 1_700_000_000_000 + i if i % 3 else None,
                "connector_ts_ms": 1_700_000_000_100 + i,
                "features_ts_ms": 1_700_000_000_200 + i,
            }
        )
    return out


def test_a_null_feature_becomes_nan_in_a_float32_matrix():
    x = core.matrix([{"values": [1.5, None, 3.0]}], 3)
    assert x.dtype == np.float32 and x.shape == (1, 3)
    assert np.isnan(x[0, 1]) and x[0, 0] == np.float32(1.5)


def test_a_vector_of_the_wrong_length_is_refused_not_padded():
    with pytest.raises(ValueError, match="values"):
        core.matrix([{"values": [1.0, 2.0]}], 3)


def test_scores_equal_the_offline_booster_exactly(bundle):
    rs = rows(200)
    got = core.score_batch(bundle, rs, {"A": 0.5, "B": 0.5}, now_ms=1_700_000_001_000)
    x = core.matrix(rs, len(NAMES))
    d = xgb.DMatrix(x, feature_names=NAMES, missing=np.nan)
    best = (0, bundle.best_iteration + 1)  # what training tuned and the evaluation scored
    ref = bundle.booster.predict(d, iteration_range=best)
    assert [s["score"] for s in got] == [float(v) for v in ref]
    full = bundle.booster.predict(d)  # all trees: NOT what the model was evaluated as
    assert not np.array_equal(ref, full)  # the check above is not vacuous


def test_candidates_are_exactly_the_rows_at_or_above_the_lowest_bank_threshold(bundle):
    rs = rows(300)
    thr = {"A": 0.3, "B": 0.6}
    got = core.score_batch(bundle, rs, thr, now_ms=1)
    for s in got:
        assert s["is_candidate"] == (s["score"] >= 0.3)
    assert any(s["is_candidate"] for s in got) and not all(s["is_candidate"] for s in got)


def test_only_candidates_carry_features_and_contributions(bundle):
    got = core.score_batch(bundle, rows(300), {"A": 0.4, "B": 0.4}, now_ms=1)
    for s in got:
        if s["is_candidate"]:
            assert len(s["values"]) == len(NAMES) and 1 <= len(s["top_contribs"]) <= 5
        else:
            assert s["values"] == [] and s["top_contribs"] == []


def test_top_contributions_are_the_five_largest_by_absolute_value_without_the_bias(bundle):
    rs = rows(100)
    got = core.score_batch(bundle, rs, {"A": 0.0, "B": 0.0}, now_ms=1)  # everything is a candidate
    x = core.matrix(rs, len(NAMES))
    contribs = bundle.booster.predict(
        xgb.DMatrix(x, feature_names=NAMES, missing=np.nan),
        pred_contribs=True,
        iteration_range=(0, bundle.best_iteration + 1),
    )
    for i, s in enumerate(got):
        top = s["top_contribs"]
        assert [c["feature"] for c in top] != [] and "bias" not in " ".join(
            c["feature"] for c in top
        )
        mags = [abs(c["contribution"]) for c in top]
        assert mags == sorted(mags, reverse=True) and len(top) == 5
        expected = sorted(range(len(NAMES)), key=lambda j: -abs(contribs[i, j]))[:5]
        assert {c["feature"] for c in top} == {NAMES[j] for j in expected}
        # a null feature value is reported as null, not as NaN
        for c in top:
            assert c["value"] is None or isinstance(c["value"], float)


def test_the_contributions_and_the_bias_add_up_to_the_raw_margin(bundle):
    rs = rows(50)
    x = core.matrix(rs, len(NAMES))
    d = xgb.DMatrix(x, feature_names=NAMES, missing=np.nan)
    best = (0, bundle.best_iteration + 1)
    c = bundle.booster.predict(d, pred_contribs=True, iteration_range=best)
    margin = bundle.booster.predict(d, output_margin=True, iteration_range=best)
    np.testing.assert_allclose(c.sum(axis=1), margin, rtol=1e-4, atol=1e-5)


def test_every_score_names_its_model_and_keeps_the_row_identity_and_timestamps(bundle):
    rs = rows(30)
    got = core.score_batch(bundle, rs, {"A": 0.5, "B": 0.5}, now_ms=1_700_000_005_000)
    for r, s in zip(rs, got, strict=True):
        assert (s["model_name"], s["model_version"], s["spec_version"]) == ("aml-xgb", "3", 1)
        for k in (
            "tx_id", "bank_id", "event_ts_ms", "sender_key", "receiver_key",
            "amount_paid_usd_cents", "replay_emit_ts_ms", "connector_ts_ms", "features_ts_ms",
        ):  # fmt: skip
            assert s[k] == r[k]
        assert s["scored_ts_ms"] == 1_700_000_005_000


def test_every_score_is_a_valid_score_avsc_record(bundle):
    for s in core.score_batch(bundle, rows(100), {"A": 0.2, "B": 0.2}, now_ms=1):
        fastavro.validation.validate(s, SCORE_SCHEMA)


def test_a_row_of_another_spec_version_is_split_off_never_scored(bundle):
    mixed = rows(5) + rows(3, spec_version=2)
    ok, bad = core.partition_by_spec(bundle, mixed)
    assert len(ok) == 5 and len(bad) == 3 and all(r["spec_version"] == 2 for r in bad)
    with pytest.raises(core.SpecMismatch):
        core.score_batch(bundle, mixed, {"A": 0.5, "B": 0.5}, now_ms=1)


def test_the_dlq_record_for_a_mismatch_names_the_versions_and_carries_no_features(bundle):
    bad = rows(1, spec_version=2)[0]
    rec = core.dlq_for_mismatch(bad, bundle, "tx.features", 4, 77)
    assert rec["error_code"] == "SPEC_MISMATCH"
    assert "spec_version 2" in rec["error_detail"] or "2" in rec["error_detail"]
    assert "1" in rec["error_detail"].replace(str(bad["tx_id"]), "")
    assert (rec["source_topic"], rec["partition"], rec["offset"]) == ("tx.features", 4, 77)
    assert "values" not in rec and str(bad["values"]) not in json.dumps(rec)  # not copied over
    assert str(bad["tx_id"]) in rec["error_detail"]


def test_a_batch_with_no_threshold_is_a_configuration_error(bundle):
    with pytest.raises(ValueError, match="threshold"):
        core.score_batch(bundle, rows(3), {}, now_ms=1)


def test_an_empty_batch_gives_no_scores(bundle):
    assert core.score_batch(bundle, [], {"A": 0.5}, now_ms=1) == []


def test_a_model_without_a_best_iteration_is_refused_not_served_with_all_its_trees(bundle):
    with pytest.raises(ValueError, match="best_iteration"):
        core.ModelBundle(bundle.booster, "m", "1", 1, NAMES, best_iteration=None)


# --- the inference-thread pin (D86 update 3) ---------------------------------------------------


def test_pinning_inference_threads_sets_the_boosters_nthread_and_nothing_else():
    import json

    import numpy as np
    import xgboost as xgb

    rng = np.random.default_rng(0)
    x = rng.normal(size=(500, 4)).astype(np.float32)
    y = (x[:, 0] > 0).astype(int)
    booster = xgb.train({"nthread": 8}, xgb.DMatrix(x, y), num_boost_round=5)
    before = booster.inplace_predict(x)
    core.pin_inference_threads(booster, 1)
    config = json.loads(booster.save_config())
    assert config["learner"]["generic_param"]["nthread"] == "1"
    assert np.array_equal(booster.inplace_predict(x), before)  # same bits, 1 thread or 8


def test_inference_threads_must_be_positive():
    with pytest.raises(ValueError, match="at least 1"):
        core.pin_inference_threads(object(), 0)


def test_scorer_recv_ts_ms_is_written_and_is_not_after_scored_ts_ms(bundle):
    """P2-B01.2: the receive time the service captured is stamped next to `scored_ts_ms`."""
    got = core.score_batch(
        bundle, rows(4), {"A": 0.5, "B": 0.5}, now_ms=1_700_000_005_000,
        recv_ms=1_700_000_004_900,
    )  # fmt: skip
    assert got
    for s in got:
        assert s["scorer_recv_ts_ms"] == 1_700_000_004_900
        assert s["scorer_recv_ts_ms"] <= s["scored_ts_ms"]
        fastavro.validation.validate(s, SCORE_SCHEMA)


def test_scorer_recv_ts_ms_is_null_when_the_caller_gives_none(bundle):
    """Callers that never had a receive time (offline scripts) keep working, with a null."""
    got = core.score_batch(bundle, rows(2), {"A": 0.5, "B": 0.5}, now_ms=5)
    assert [s["scorer_recv_ts_ms"] for s in got] == [None, None]
    for s in got:
        fastavro.validation.validate(s, SCORE_SCHEMA)


def test_a_receive_time_after_the_scored_time_is_refused(bundle):
    with pytest.raises(ValueError, match="recv_ms"):
        core.score_batch(bundle, rows(2), {"A": 0.5}, now_ms=5, recv_ms=6)
