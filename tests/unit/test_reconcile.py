"""ops/reconcile.py: the scaffold of `compare` (HUMAN-OWNED) and the parts around it.

`compare` is HUMAN-OWNED; the fixture is hand-built so every expected number can be read off it.
"""

import json

import pytest

from ops import reconcile
from ops.reconcile import Actual, Expected, ReconcileReport

pytestmark = pytest.mark.unit

# golden: tx 1, 2, 4 alert; five scored
EXPECTED = Expected(
    alerts=frozenset({1, 2, 4}),
    scores={1: 0.9, 2: 0.8, 3: 0.1, 4: 0.7, 5: 0.2},
)
CASE = ("A", "A:S1", "2022-09-05")
# the fault run: tx 3 alerted (extra), tx 4 did not (lost); tx 2 was scored twice (a scorer kill);
# tx 5 scored differently; one case key twice
ACTUAL = Actual(
    alerts=frozenset({1, 2, 3}),
    case_keys=[CASE, ("B", "B:S9", "2022-09-05"), CASE],
    score_records=[(1, 0.9), (2, 0.8), (2, 0.8), (3, 0.1), (4, 0.7), (5, 0.25)],
)


def test_compare_finds_lost_and_extra():
    r = reconcile.compare(EXPECTED, ACTUAL)
    assert r.lost == [4]
    assert r.extra == [3]


def test_compare_finds_duplicate_case_keys():
    assert reconcile.compare(EXPECTED, ACTUAL).dup_cases == [CASE]


def test_compare_counts_duplicate_score_records():
    assert reconcile.compare(EXPECTED, ACTUAL).duplicates_produced == {2: 2}


def test_compare_finds_score_mismatches():
    assert reconcile.compare(EXPECTED, ACTUAL).score_mismatches == [5]


def test_compare_of_a_clean_run_is_all_zero():
    clean = Actual(
        alerts=EXPECTED.alerts,
        case_keys=[CASE, ("B", "B:S9", "2022-09-05")],
        score_records=sorted(EXPECTED.scores.items()),
    )
    r = reconcile.compare(EXPECTED, clean)
    assert (r.lost, r.extra, r.dup_cases, r.duplicates_produced, r.score_mismatches) == (
        [], [], [], {}, [],
    )  # fmt: skip


def test_scores_are_compared_exactly_not_within_a_tolerance():
    exp = Expected(frozenset(), {1: 0.1 + 0.2})
    near = Actual(frozenset(), [], [(1, 0.3)])  # 0.30000000000000004 != 0.3
    assert reconcile.compare(exp, near).score_mismatches == [1]
    same = Actual(frozenset(), [], [(1, 0.1 + 0.2)])
    assert reconcile.compare(exp, same).score_mismatches == []


def test_a_mismatch_is_counted_once_per_tx_id_and_a_duplicate_is_checked_against_the_golden():
    exp = Expected(frozenset(), {7: 0.5, 8: 0.5})
    act = Actual(frozenset(), [], [(7, 0.5), (7, 0.6), (7, 0.7), (8, 0.4), (8, 0.4)])
    r = reconcile.compare(exp, act)
    assert r.score_mismatches == [7, 8]  # 7 has two wrong records, still one entry
    assert r.duplicates_produced == {7: 3, 8: 2}
    two_wrong_agreeing = Actual(frozenset(), [], [(7, 0.9), (7, 0.9)])
    assert reconcile.compare(exp, two_wrong_agreeing).score_mismatches == [7, 8]  # 8 never scored


def test_a_score_on_only_one_side_is_a_mismatch():
    exp = Expected(frozenset(), {1: 0.5, 2: 0.5})
    act = Actual(frozenset(), [], [(1, 0.5), (3, 0.5)])  # 2 never scored, 3 has no golden score
    assert reconcile.compare(exp, act).score_mismatches == [2, 3]


def test_a_nan_score_is_a_mismatch():
    nan = float("nan")
    exp = Expected(frozenset(), {1: nan})
    assert reconcile.compare(exp, Actual(frozenset(), [], [(1, nan)])).score_mismatches == [1]


def test_every_list_is_ascending_whatever_the_input_order():
    exp = Expected(frozenset({9, 3, 5}), {})
    act = Actual(
        frozenset(),
        [("B", "x", "d"), ("A", "y", "d"), ("B", "x", "d"), ("A", "y", "d")],
        [(9, 1.0), (4, 1.0), (9, 1.0), (4, 1.0)],
    )
    r = reconcile.compare(exp, act)
    assert r.lost == [3, 5, 9] and r.dup_cases == [("A", "y", "d"), ("B", "x", "d")]
    assert list(r.duplicates_produced) == [4, 9]


def test_compare_has_the_documented_signature_and_outputs():
    import inspect

    sig = inspect.signature(reconcile.compare)
    assert list(sig.parameters) == ["expected", "actual"]
    assert sig.return_annotation in (ReconcileReport, "ReconcileReport")
    doc = reconcile.compare.__doc__ or ""
    for name in ("lost", "extra", "dup_cases", "duplicates_produced", "score_mismatches"):
        assert name in doc
    assert set(ReconcileReport.__dataclass_fields__) == {
        "lost", "extra", "dup_cases", "duplicates_produced", "score_mismatches",
    }  # fmt: skip


def test_the_owner_marker_is_in_the_source_and_the_todo_is_gone():
    import inspect

    src = inspect.getsource(reconcile.compare)
    assert "OWNER: human" in src and "TODO(human)" not in src


# --- verdict and report ------------------------------------------------------------------------


def test_verdict_passes_only_when_the_four_numbers_are_zero():
    ok = ReconcileReport(duplicates_produced={7: 2})  # duplicates are reported, not a failure
    assert reconcile.verdict(ok) == {
        "lost": 0, "extra": 0, "dup_cases": 0, "score_mismatches": 0,
        "duplicates_produced": 1, "passed": True,
    }  # fmt: skip
    for field in ("lost", "extra", "score_mismatches"):
        assert reconcile.verdict(ReconcileReport(**{field: [1]}))["passed"] is False
    assert reconcile.verdict(ReconcileReport(dup_cases=[CASE]))["passed"] is False


def test_report_dict_counts_and_truncates():
    r = ReconcileReport(lost=list(range(100)), duplicates_produced={1: 3, 2: 2})
    d = reconcile.report_dict(r, listed=5)
    assert d["lost"] == {"count": 100, "first": [0, 1, 2, 3, 4]}
    assert d["duplicates_produced"]["count"] == 2
    assert d["duplicates_produced"]["records_beyond_the_first"] == 3
    json.dumps(d)


# --- counters that restart ---------------------------------------------------------------------


def test_reset_aware_counter_sums_segments():
    c = reconcile.ResetAwareCounter()
    assert c.total is None
    for v in (0, 5, 9, 2, 4, 1):  # reset after 9, reset after 4
        c.observe(v)
    assert c.total == 9 + 4 + 1
    assert c.resets == 2 and c.samples == 6


def test_reset_aware_counter_without_reset_is_the_last_reading():
    c = reconcile.ResetAwareCounter()
    for v in (1, 1, 7):
        c.observe(v)
    assert c.total == 7 and c.resets == 0


def test_parse_prometheus_sums_labelled_samples_and_ignores_comments():
    text = (
        "# HELP rows_scored_total x\n# TYPE rows_scored_total counter\n"
        'rows_scored_total{a="1"} 3.0\nrows_scored_total{a="2"} 4.0\nother 9\n'
        "rows_scored_created 1.7e9\n"
    )
    assert reconcile.parse_prometheus(text, ["rows_scored_total"]) == {"rows_scored_total": 7.0}


# --- the golden cache --------------------------------------------------------------------------


def test_golden_cache_round_trips_scores_exactly(tmp_path):
    exp = Expected(frozenset({3, 9}), {3: 0.1 + 0.2, 9: 1e-17, 4: 0.9999999999999999})
    reconcile.write_expected(exp, {"model_version": "7"}, tmp_path)
    back, meta = reconcile.read_expected(tmp_path)
    assert back == exp and meta["model_version"] == "7" and meta["n_scores"] == 3


def test_expected_from_actual_refuses_a_golden_run_with_duplicates():
    dup = Actual(frozenset(), [], [(1, 0.5), (1, 0.5)])
    with pytest.raises(ValueError, match="twice"):
        reconcile.expected_from_actual(dup)
    ok = Actual(frozenset({1}), [], [(1, 0.5), (2, 0.1)])
    assert reconcile.expected_from_actual(ok) == Expected(frozenset({1}), {1: 0.5, 2: 0.1})


# --- the summary -------------------------------------------------------------------------------


def _run(lost, dup, passed=True, invalid=None):
    return {
        "run": 1,
        "invalid": invalid,
        "verdict": {"passed": passed},
        "report": {
            "lost": {"count": lost},
            "extra": {"count": 0},
            "dup_cases": {"count": 0},
            "score_mismatches": {"count": 0},
            "duplicates_produced": {"count": dup, "records_beyond_the_first": dup},
        },
        "evidence": {"duplicates_suppressed": {"total": 10 * dup}},
        "faults_fired": 4,
    }


def test_summarize_gives_median_and_max_and_counts_failures():
    s = reconcile.summarize(
        [_run(0, 2), _run(0, 4), _run(3, 6, passed=False), _run(0, 0, None, "x")]
    )
    n = s["numbers"]
    assert n["duplicates_produced"] == {
        "median": 3.0,
        "max": 6.0,
        "runs_with_value": 4,
        "missing": 0,
    }
    assert n["lost"]["max"] == 3.0
    assert n["duplicates_suppressed"]["max"] == 60.0
    assert n["flink_late_legs"] == {"median": None, "max": None, "runs_with_value": 0, "missing": 4}
    assert (s["runs"], s["runs_passed"], s["runs_failed"], s["runs_invalid"]) == (4, 2, 1, 1)


def test_summarize_never_turns_a_missing_number_into_zero():
    s = reconcile.summarize([{"run": 1, "verdict": {"passed": None}}])
    assert s["numbers"]["lost"]["median"] is None and s["runs_passed"] == 0


def test_write_summary_reads_runs_in_numeric_order(tmp_path):
    for i in (10, 2, 1):
        d = tmp_path / f"run_{i}"
        d.mkdir()
        (d / "reconcile.json").write_text(json.dumps({**_run(0, i), "run": i}))
    out = reconcile.write_summary(tmp_path, git_sha="abc")
    doc = json.loads(out.read_text())
    assert doc["run_dirs"] == [1, 2, 10] and doc["git_sha"] == "abc" and doc["runs"] == 3


def test_a_saved_run_loads_back_identically(tmp_path):
    reconcile.save_actual(ACTUAL, tmp_path)
    back = reconcile.load_actual(tmp_path)
    assert back == ACTUAL or (
        back.alerts == ACTUAL.alerts
        and list(back.case_keys) == list(ACTUAL.case_keys)
        and list(back.score_records) == list(ACTUAL.score_records)
    )
    assert json.loads((tmp_path / "actual_alerts.json").read_text()) == [1, 2, 3]


def test_per_run_row_reads_the_numbers_and_the_faults_of_a_run():
    run = _run(0, 3)
    run["verdict"] = {"lost": 0, "extra": 0, "dup_cases": 0, "score_mismatches": 0,
                      "duplicates_produced": 3, "passed": True}  # fmt: skip
    faults = {"events": [{"kind": "scorer_kill", "during_replay": True},
                         {"kind": "alerts_kill", "during_replay": False}]}  # fmt: skip
    row = reconcile.per_run_row(run, faults)
    assert row["run"] == 1 and row["passed"] is True and row["duplicates_produced"] == 3
    assert row["duplicates_produced_extra_records"] == 3 and row["duplicates_suppressed"] == 30
    assert row["faults_during_replay"] == ["scorer_kill"]
    assert reconcile.per_run_row({"run": 2}, None)["lost"] is None  # nothing is turned into 0
