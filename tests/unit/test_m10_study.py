"""The study's pure parts (M10 B3 to B6): selection rule, assignment plan, summary. No database."""

import csv
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from eval import m10_study as s

pytestmark = pytest.mark.unit


def candidates(per_type: int = 8, fps: int = 60) -> list[s.Candidate]:
    out = []
    n = 1000
    for p in s.PATTERNS:
        for _ in range(per_type):
            n += 1
            out.append(s.Candidate(n, "clean", p, passed=(n % 7 != 0)))
    for _ in range(fps):
        n += 1
        out.append(s.Candidate(n, "false_positive", None, passed=(n % 5 != 0)))
    return out


def test_the_selection_is_20_and_20_plus_two_practice_outside_the_pool_and_deterministic() -> None:
    cands = candidates()
    a = s.select(cands)
    assert len(a.laundering) == 20 and len(a.false_positive) == 20
    assert len(set(a.pool)) == 40
    assert {a.practice_laundering, a.practice_false_positive}.isdisjoint(a.pool)
    assert a == s.select(list(reversed(cands)))  # the order of the input does not matter
    kinds = {c.case_id: c for c in cands}
    assert all(kinds[c].kind == "clean" for c in a.laundering)
    assert all(kinds[c].kind == "false_positive" for c in a.false_positive)
    assert all(kinds[c].passed for c in a.pool)  # only validator-passed drafts


def test_laundering_cases_are_spread_over_pattern_types_round_robin() -> None:
    cands = candidates()
    sel = s.select(cands)
    by = {c.case_id: c.pattern for c in cands}
    counts = Counter(by[c] for c in sel.laundering)
    assert set(counts) == set(s.PATTERNS)
    assert max(counts.values()) - min(counts.values()) <= 1  # 2,2,2,2,3,3,3,3
    assert [by[c] for c in sel.laundering[:8]] == list(s.PATTERNS)


def test_a_pattern_type_that_runs_out_is_skipped_and_the_rest_fill_up() -> None:
    cands = [c for c in candidates(per_type=8) if c.pattern != "STACK" or c.case_id % 5 == 0]
    sel = s.select(cands)
    assert len(sel.laundering) == 20


def test_the_rank_is_the_documented_hash_and_excluded_cases_never_get_in() -> None:
    import hashlib

    assert s.rank(7) == hashlib.sha256(b"m10-study-v1:7").hexdigest()
    cands = candidates() + [
        s.Candidate(12, "clean", "STACK"),
        s.Candidate(1, "false_positive", None),
    ]
    sel = s.select(cands)
    assert 12 not in sel.pool and 1 not in sel.pool
    assert 12 not in {sel.practice_laundering} and 1 not in {sel.practice_false_positive}


def test_too_few_passing_cases_is_an_error_not_a_smaller_study() -> None:
    cands = [c for c in candidates() if c.kind == "clean" or c.case_id % 4 == 0][:150]
    few_fp = [c for c in cands if c.kind == "clean"] + [
        s.Candidate(9000 + i, "false_positive", None) for i in range(10)
    ]
    with pytest.raises(RuntimeError, match="needs 21"):
        s.select(few_fp)


def test_quarters_are_balanced_and_disjoint() -> None:
    sel = s.select(candidates())
    q = s.quarters(sel)
    assert [len(x) for x in q] == [10, 10, 10, 10]
    assert sorted(c for x in q for c in x) == sorted(sel.pool)
    for x in q:
        assert sum(c in sel.laundering for c in x) == 5


def test_each_reviewer_does_2_practice_then_two_blocks_of_ten_in_their_mode_order() -> None:
    sel = s.select(candidates())
    for k in range(1, 6):
        plan = s.assignments(f"R{k}", k, sel)
        assert [a.position for a in plan] == list(range(1, 23))
        assert [a.practice for a in plan] == [True, True] + [False] * 20
        study = [a for a in plan if not a.practice]
        assert Counter(a.mode for a in study) == {"baseline": 10, "assisted": 10}
        first_mode = study[0].mode
        assert first_mode == ("baseline" if k % 2 else "assisted")  # odd: baseline first
        assert [a.mode for a in study[:10]] == [first_mode] * 10
        # both modes get 5 laundering and 5 false positives
        for mode in ("baseline", "assisted"):
            assert sum(a.source_case_id in sel.laundering for a in study if a.mode == mode) == 5
    # practice: one case in each mode, the same for everyone, outside the pool
    p = s.assignments("R1", 1, sel)[:2]
    assert [a.mode for a in p] == ["baseline", "assisted"]


def test_with_four_reviewers_every_case_is_seen_once_per_mode() -> None:
    sel = s.select(candidates())
    facts = s.balance_facts(4, sel)
    assert facts["cases_seen_in_both_modes"] == 40 and facts["cases_seen_in_one_mode_only"] == 0
    assert facts["views"] == 80 and facts["baseline_first"] == 2 and facts["assisted_first"] == 2


def test_three_and_five_reviewers_cannot_balance_and_say_so() -> None:
    sel = s.select(candidates())
    three = s.balance_facts(3, sel)
    assert three["cases_seen_in_both_modes"] == 20 and three["cases_seen_in_one_mode_only"] == 20
    assert (three["baseline_first"], three["assisted_first"]) == (2, 1)
    five = s.balance_facts(5, sel)
    assert five["cases_seen_in_both_modes"] == 40 and five["cases_seen_three_times"] == 20
    assert (five["baseline_first"], five["assisted_first"]) == (3, 2)


def test_a_dry_run_code_follows_the_first_reviewers_plan() -> None:
    sel = s.select(candidates())
    assert s.reviewer_number("R0-dryrun", 1) == 1 and s.reviewer_number("R3", 1) == 3
    a = s.assignments("R0-dryrun", 1, sel)
    b = s.assignments("R1", 1, sel)
    assert {x.source_case_id for x in a} == {x.source_case_id for x in b}


def row(
    who: str, mode: str, seconds: float, correct: bool, ratio: float | None, practice=False, **kw
):
    return {
        "reviewer": who, "case": "S01", "practice": practice, "mode": mode, "order": 1,
        "seconds": seconds, "n_view_starts": kw.get("n", 1),
        "seconds_from_first_view": kw.get("first", seconds), "decision": "escalate",
        "correct": correct,
        "edit_distance_ratio": ratio, "likert_trusted_summary": kw.get("t"),
        "likert_graph_helped": kw.get("g"), "likert_would_use": kw.get("u"),
    }  # fmt: skip


def test_the_summary_is_medians_and_counts_with_n_and_leaves_practice_out() -> None:
    rows = [
        row("R1", "baseline", 60, True, None),
        row("R1", "baseline", 100, False, None),
        row("R1", "baseline", 80, True, None),
        row("R1", "assisted", 30, True, 0.0, t=4, g=3, u=5),
        row("R1", "assisted", 50, True, 0.4),
        row("R2", "assisted", 40, False, 0.05, t=2, g=2, u=1),
        row("R2", "baseline", 999, True, None, practice=True),
    ]
    out = s.summarize(rows)
    assert out["n_reviewers"] == 2 and out["n_decisions_study_cases"] == 6
    assert out["n_practice_decisions_excluded"] == 1
    assert out["pooled"]["baseline"] == {"n": 3, "median_seconds": 80.0, "correct": 2}
    assert out["pooled"]["assisted"] == {"n": 3, "median_seconds": 40.0, "correct": 2}
    assert out["per_reviewer"]["R1"]["assisted"]["median_seconds"] == 40.0
    assert out["per_reviewer"]["R2"]["baseline"] == {"n": 0, "median_seconds": None, "correct": 0}
    assert out["assisted_draft_kept"] == {
        "definition": "edit_distance_ratio <= 0.1 (no edit counts as 0)", "kept": 2, "of": 3,
    }  # fmt: skip
    assert out["likert"]["likert_would_use"]["counts"] == {1: 1, 5: 1}
    assert "p_value" not in str(out) and "p-value" not in str(out)


def test_the_csv_round_trips_and_has_no_name_or_truth_column(tmp_path: Path) -> None:
    rows = [
        row("R1", "assisted", 12.5, True, 0.0, t=4, g=3, u=5),
        row("R1", "baseline", 9.0, False, None),
    ]
    path = tmp_path / "raw.csv"
    s.write_csv(rows, path)
    header = next(csv.reader(path.open()))
    assert tuple(header) == s.CSV_COLUMNS
    assert not {"source_case_id", "truth", "pattern", "name"} & set(header)
    back = s.read_csv(path)
    assert (
        back[0]["seconds"] == 12.5
        and back[0]["correct"] is True
        and back[0]["likert_would_use"] == 5
    )
    assert back[1]["edit_distance_ratio"] is None and back[1]["likert_would_use"] is None
    assert s.summarize(back) == s.summarize(rows)


def test_a_case_opened_twice_counts_two_view_starts_and_a_longer_time_from_the_first() -> None:
    t0 = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)
    decided = t0 + timedelta(seconds=100)
    once = s.view_timing([t0], decided)
    assert once == (1, 100.0)  # one open: both rules give the same time
    twice = s.view_timing([t0, t0 + timedelta(seconds=70)], decided)
    assert twice[0] == 2
    latest = (decided - (t0 + timedelta(seconds=70))).total_seconds()  # the primary `seconds`
    assert twice[1] == 100.0 and twice[1] > latest == 30.0
    assert s.view_timing([], decided) == (0, None)


def test_the_summary_counts_reopened_decisions_and_gives_both_medians_per_mode() -> None:
    rows = [
        row("R1", "baseline", 30, True, None, n=2, first=100),
        row("R1", "baseline", 50, True, None),
        row("R1", "assisted", 20, True, 0.0, n=3, first=90),
        row("R1", "assisted", 40, True, 0.0),
        row("R1", "assisted", 999, True, 0.0, practice=True, n=5, first=999),
    ]
    t = s.summarize(rows)["timing"]["pooled"]
    assert t["baseline"] == {
        "n": 2, "decisions_with_n_view_starts_gt_1": 1,
        "median_seconds_latest_view": 40.0, "median_seconds_first_view": 75.0,
    }  # fmt: skip
    assert t["assisted"]["decisions_with_n_view_starts_gt_1"] == 1  # practice left out
    assert t["assisted"]["median_seconds_first_view"] == 65.0
    assert s.summarize(rows)["pooled"]["baseline"]["median_seconds"] == 40.0  # primary unchanged
