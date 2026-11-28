"""eval/m07_stop_a.py: the summary of the gate previews at M07 stop A."""

import copy

import pytest

from eval import m07_stop_a as stop_a

pytestmark = pytest.mark.unit


def preview(champion_s: float = 0.010, challenger_s: float = 0.012, **over) -> dict:
    doc = {
        "dry_run": True,
        "held": False,
        "serving_alias_moved": False,
        "promote": challenger_s <= 1.5 * champion_s,
        "git_sha": "abc",
        "git_dirty": False,
        "config": {"tolerances": {"pr_auc": 0.002, "f1": 0.005}, "time_factor": 1.5},
        "gate_set": {"rows": 10, "positives": 2},
        "thresholds": {"source": "yaml", "by_bank": {"A": 0.5}},
        "champion": {"model_version": "3", "pr_auc": 0.40, "f1": 0.30},
        "challenger": {"model_version": "6", "pr_auc": 0.399, "f1": 0.31, "build": {"b": 1}},
        "margins": {"pr_auc": -0.001, "f1": 0.01},
        "score_difference": {"max_abs": 0.0, "rows_that_differ": 0},
        "timing_seconds": {
            "champion": [champion_s] * 3,
            "challenger": [challenger_s] * 3,
        },
        "checks": [
            {"name": "pr_auc", "passed": True, "reason": ""},
            {
                "name": "inference_time",
                "passed": challenger_s <= 1.5 * champion_s,
                "reason": "" if challenger_s <= 1.5 * champion_s else "slow",
            },
        ],
        "reasons": [] if challenger_s <= 1.5 * champion_s else ["slow"],
    }
    doc.update(over)
    return doc


def test_margins_come_with_the_room_left_before_the_tolerance() -> None:
    out = stop_a.summarise_previews([preview(), preview()])
    assert out["pr_auc"]["margin"] == pytest.approx(-0.001)
    assert out["pr_auc"]["room_before_failing"] == pytest.approx(0.001)
    assert out["f1"]["room_before_failing"] == pytest.approx(0.015)
    assert out["previews"] == 2 and out["previews_that_would_pass"] == 2


def test_timing_noise_is_the_spread_of_the_ratio_across_previews() -> None:
    out = stop_a.summarise_previews([preview(0.010, 0.012), preview(0.010, 0.016)])
    t = out["inference_time"]
    assert t["ratio_min"] == pytest.approx(1.2) and t["ratio_max"] == pytest.approx(1.6)
    assert t["limit"] == 1.5
    assert t["previews_that_pass"] == 1 and out["previews_that_would_pass"] == 1
    assert out["reasons_seen"] == ["slow"]
    assert t["per_preview"][1]["champion_median_s"] == pytest.approx(0.010)


@pytest.mark.parametrize(
    "over", [{"dry_run": False}, {"serving_alias_moved": True}, {"held": True}]
)
def test_anything_but_a_preview_is_refused(over: dict) -> None:
    with pytest.raises(ValueError, match="preview"):
        stop_a.summarise_previews([preview(), preview(**over)])


def test_previews_of_different_comparisons_are_not_pooled() -> None:
    other = copy.deepcopy(preview())
    other["challenger"]["model_version"] = "7"
    with pytest.raises(ValueError, match="same comparison"):
        stop_a.summarise_previews([preview(), other])
    moved = preview()
    moved["margins"] = {"pr_auc": -0.0005, "f1": 0.01}
    with pytest.raises(ValueError, match="same comparison"):
        stop_a.summarise_previews([preview(), moved])


def test_no_previews_is_an_error() -> None:
    with pytest.raises(ValueError, match="no preview"):
        stop_a.summarise_previews([])


def test_trees_are_compared_over_the_challengers_rounds_only() -> None:
    champion = ["t0", "t1", "t2", "extra"]
    same = stop_a.compare_trees(champion, ["t0", "t1", "t2"])
    assert same["identical"] and same["trees_compared"] == 3 and same["champion_trees"] == 4
    changed = stop_a.compare_trees(champion, ["t0", "tX", "t2"])
    assert not changed["identical"] and changed["first_differing_tree"] == 1
    longer = stop_a.compare_trees(["t0"], ["t0", "t1"])
    assert not longer["identical"] and longer["first_differing_tree"] == 1


def test_the_control_needs_equal_rows_scores_and_trees() -> None:
    recorded = {"train_rows": 5, "train_positives": 1, "features_tx_snapshot_id": 9}
    trained = {"data": {"train_rows": 5, "train_positives": 1, "features_tx_snapshot_id": 9}}
    previews = stop_a.summarise_previews([preview()])
    trees = {"identical": True}
    assert stop_a.control_verdict(recorded, trained, previews, trees)["reproduces_champion"]
    for bad_trained, bad_previews, bad_trees in (
        ({"data": {**trained["data"], "train_rows": 6}}, previews, trees),
        (
            trained,
            {**previews, "score_difference": {"max_abs": 1e-9, "rows_that_differ": 1}},
            trees,
        ),
        (trained, previews, {"identical": False}),
    ):
        got = stop_a.control_verdict(recorded, bad_trained, bad_previews, bad_trees)
        assert not got["reproduces_champion"]
