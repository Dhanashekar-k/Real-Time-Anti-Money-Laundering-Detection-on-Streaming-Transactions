"""The M06 targeted check that decides which system prompt is frozen (D65). No key, no money.

Pinned: which validation cases it takes, that it is Haiku low only with one attempt each, the
owner's decision rule as pre-registered, and that a frozen prompt is the file in the tree.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from eval import m06_targeted_check as check
from eval import m06_tuning as tuning
from services.agent import client

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]


def tuning_set():
    cases, well = [], []
    cid = 0
    for label, n in (("CYCLE", 7), ("FAN-IN", 7), ("FAN-OUT", 6), ("GATHER-SCATTER", 6),
                     ("RANDOM", 6), ("SCATTER-GATHER", 6), ("STACK", 2)):  # fmt: skip
        for _ in range(n):
            cid += 1
            cases.append({"case_id": cid, "kind": "clean", "label": label})
            well.append(cid)
    outside = {"case_id": 900, "kind": "clean", "label": "CYCLE"}
    fps = list(range(500, 515))
    cases += [outside] + [{"case_id": i, "kind": "false_positive", "label": "NONE"} for i in fps]
    return cases, well, fps


def test_it_takes_20_of_the_40_tuning_cases_over_the_types_and_the_same_15_false_positives():
    cases, tuned_well, tuned_fps = tuning_set()
    well, fps = check.select_check_cases(cases, tuned_well, tuned_fps)
    label = {c["case_id"]: c["label"] for c in cases}
    counts = {}
    for i in well:
        counts[label[i]] = counts.get(label[i], 0) + 1
    assert len(well) == 20 and set(well) <= set(tuned_well)
    assert counts == {"CYCLE": 3, "FAN-IN": 3, "FAN-OUT": 3, "GATHER-SCATTER": 3,
                      "RANDOM": 3, "SCATTER-GATHER": 3, "STACK": 2}  # fmt: skip
    assert fps == sorted(tuned_fps)
    assert (well, fps) == check.select_check_cases(cases, tuned_well, tuned_fps)


def test_the_plan_is_35_calls_of_haiku_low_with_one_prompt():
    plan = tuning.build_plan(list(range(35)), [check.ARM], [check.CONFIG])
    assert len(plan) == 35
    assert {(arm, config) for _, arm, config in plan} == {("anchored", "haiku_low")}
    assert (check.CONFIG.model_key, check.CONFIG.effort) == ("haiku", "low")


def scored(correct, over, no_draft=0, n_well=20, n_fp=15):
    return {
        "well_covered": {"n": n_well, "correct": correct},
        "false_positive": {"n": n_fp, "over_call": over, "no_draft": no_draft},
    }


@pytest.mark.parametrize(
    ("correct", "over", "no_draft", "freeze"),
    [
        (4, 8, 0, "anchored"),  # both thresholds exactly
        (20, 0, 0, "anchored"),
        (4, 9, 0, "original"),  # one false pattern too many
        (3, 0, 0, "original"),  # too few correct
        (10, 7, 2, "original"),  # a false positive with no draft is not a decline
        (10, 7, 1, "anchored"),
    ],
)
def test_the_pre_registered_decision_rule(correct, over, no_draft, freeze):
    assert check.decide(scored(correct, over, no_draft))["freeze"] == freeze


@pytest.mark.parametrize("short", [{"n_well": 19}, {"n_fp": 14}])
def test_no_decision_on_an_incomplete_run(short):
    with pytest.raises(ValueError):
        check.decide(scored(10, 0, **short))


def test_a_frozen_prompt_sha_is_the_blob_of_the_prompt_in_the_tree():
    cfg = client.AgentConfig.default()
    if cfg.frozen_prompt_sha is None:
        pytest.skip("system_v1.md is not frozen")
    text = (ROOT / tuning.PROMPT_PATH).read_text()
    assert tuning.blob_sha(text) == cfg.frozen_prompt_sha
