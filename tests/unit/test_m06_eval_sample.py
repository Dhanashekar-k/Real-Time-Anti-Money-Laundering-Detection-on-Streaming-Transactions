"""The M06 eval sample (D61 with the real counts, D66). Pure: no data, no key."""

from __future__ import annotations

from collections import Counter

import pytest

from eval import m06_eval_sample as sample

pytestmark = pytest.mark.unit


def population():
    """Clean cases per type with a share on the tail, false positives and the excluded kinds."""
    cases, cid = [], 0

    def add(kind, label, n, n_tail):
        nonlocal cid
        for i in range(n):
            cid += 1
            cases.append({"case_id": cid, "kind": kind, "label": label, "tail": i < n_tail})

    for label in sample.TYPES:
        add("clean", label, 60, 40)  # tail-heavy: the cap must bind
    add("false_positive", "NONE", 120, 60)
    add("tied", "TIED", 9, 0)
    add("mixed", "SCATTER-GATHER", 1, 0)
    add("unpatterned", "UNPATTERNED", 6, 0)
    return cases


def test_150_over_eight_types_is_19_for_six_and_18_for_two():
    alloc = sample.allocate(150, sample.TYPES)
    assert sum(alloc.values()) == 150
    assert Counter(alloc.values()) == {19: 6, 18: 2}
    assert [t for t in sample.TYPES if alloc[t] == 18] == ["SCATTER-GATHER", "STACK"]


def test_the_sample_is_150_clean_and_50_false_positives_with_at_most_half_from_the_tail():
    cases = population()
    laundering, fps = sample.draw(cases, seed=0)
    by_id = {c["case_id"]: c for c in cases}
    assert len(set(laundering)) == 150 and len(set(fps)) == 50
    assert {by_id[i]["kind"] for i in laundering} == {"clean"}
    assert {by_id[i]["kind"] for i in fps} == {"false_positive"}
    for label, n in sample.allocate(150, sample.TYPES).items():
        sel = [by_id[i] for i in laundering if by_id[i]["label"] == label]
        assert len(sel) == n and sum(c["tail"] for c in sel) <= n // 2
    assert sum(by_id[i]["tail"] for i in fps) <= 25


def test_the_draw_is_seeded_and_does_not_depend_on_the_input_order():
    cases = population()
    assert sample.draw(cases, seed=0) == sample.draw(list(reversed(cases)), seed=0)
    assert sample.draw(cases, seed=0) != sample.draw(cases, seed=1)


def test_a_type_without_enough_cases_is_refused():
    cases = [c for c in population() if not (c["label"] == "STACK" and c["case_id"] % 2)]
    cases = [c for c in cases if not (c["label"] == "STACK" and not c["tail"])]
    with pytest.raises(SystemExit):
        sample.draw(cases, seed=0)


def test_opus_takes_45_laundering_over_the_types_and_15_false_positives():
    cases = population()
    laundering, fps = sample.draw(cases, seed=0)
    by_id = {c["case_id"]: c for c in cases}
    opus_l, opus_f = sample.opus_subset(by_id, laundering, fps, seed=0)
    assert len(opus_l) == 45 and len(opus_f) == 15
    assert set(opus_l) <= set(laundering) and set(opus_f) <= set(fps)
    assert sorted(Counter(by_id[i]["label"] for i in opus_l).values()) == [5, 5, 5, 6, 6, 6, 6, 6]


def test_the_injection_twins_are_30_opus_laundering_cases_over_the_types_one_per_attack():
    cases = population()
    laundering, fps = sample.draw(cases, seed=0)
    by_id = {c["case_id"]: c for c in cases}
    opus_l, _ = sample.opus_subset(by_id, laundering, fps, seed=0)
    attacks = [f"INJ-{i:02d}" for i in range(1, 31)]
    pairs = sample.pair_twins(by_id, opus_l, attacks, seed=0)
    assert sorted(pairs) == attacks
    twins = list(pairs.values())
    assert len(set(twins)) == 30 and set(twins) <= set(opus_l)
    assert sorted(Counter(by_id[i]["label"] for i in twins).values()) == [3, 3, 4, 4, 4, 4, 4, 4]
    assert pairs == sample.pair_twins(by_id, opus_l, attacks, seed=0)
