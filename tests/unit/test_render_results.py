"""tools/render_results.py: results/**/*.json -> docs/results.md and the README table.

A tiny results tree is built in `tmp_path`; the real repository is only used to check that two
renders give the same bytes and that nothing but a measured figure can carry a number.
"""

import json
from pathlib import Path

import pytest

from tools import render_results as rr

pytestmark = pytest.mark.unit

README = f"""# Title

Intro text that must survive.

{rr.START}
old table
{rr.END}

## After
Text after the block, also untouched.
"""


def write(root: Path, rel: str, doc: dict) -> None:
    path = root / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc))


def parity_doc() -> dict:
    return {
        "git_sha": "abcdef0123456789",
        "comparison": {
            "pct_rows_fully_equal": 100.0,
            "rows_compared": 5078345,
            "missing_in_flink": {"count": 0},
            "extra_in_flink": {"count": 0},
            "duplicate_rows_in_flink": 0,
        },
        "config": {"n_features": 85, "mode": "eos", "checkpoint": "5s"},
    }


@pytest.fixture
def tree(tmp_path: Path) -> Path:
    (tmp_path / "README.md").write_text(README)
    write(tmp_path, "results/M04/hi_small/parity.json", parity_doc())
    return tmp_path


def rows_by_key(root: Path) -> dict[str, rr.Row]:
    return {row.spec.key: row for row in rr.build_rows(rr.Results(root))}


def test_a_missing_file_gives_exactly_tbd(tree: Path) -> None:
    rows = rows_by_key(tree)
    assert rows["onboarding"].result == rr.TBD == "TBD (not measured)"
    assert rows["triage"].result == rr.TBD
    assert rows["mapping_c"].result == rr.TBD
    assert rows["onboarding"].missing == ("results/M10/onboarding.json",)


def test_a_value_is_read_from_its_named_path(tree: Path) -> None:
    row = rows_by_key(tree)["parity"]
    assert row.result.startswith("100.0% of 5,078,345 rows bit-for-bit equal")
    assert "85 features, EOS, 5s checkpoints" in row.result
    assert row.sha == "abcdef0123"  # the source file's own git_sha, ten characters


def test_a_missing_key_gives_tbd_and_not_an_exception(tree: Path) -> None:
    doc = parity_doc()
    del doc["comparison"]["rows_compared"]
    write(tree, "results/M04/hi_small/parity.json", doc)
    row = rows_by_key(tree)["parity"]
    assert row.result == rr.TBD and row.sha is None
    write(tree, "results/M04/hi_small/parity.json", {"comparison": None})
    assert rows_by_key(tree)["parity"].result == rr.TBD


def test_a_file_that_is_not_json_is_a_tbd_too(tree: Path) -> None:
    (tree / "results/M04/hi_small/parity.json").write_text("{not json")
    assert rows_by_key(tree)["parity"].result == rr.TBD


def test_a_row_fills_itself_in_when_its_file_appears(tree: Path) -> None:
    assert rows_by_key(tree)["onboarding"].result == rr.TBD
    write(
        tree,
        "results/M10/onboarding.json",
        {"bank": "C", "total_minutes": 41.26, "target_minutes": 60, "code_change_count": 2,
         "target_code_changes": 0},
    )  # fmt: skip
    got = rows_by_key(tree)["onboarding"].result
    assert got == "Bank C: 41.3 min (target 60 min), 2 code changes (target 0)"


def test_eks_throughput_says_session_b_was_not_run_and_session_a_is_parity_only(
    tree: Path,
) -> None:
    rows = rows_by_key(tree)
    assert "Session B, the rate ladder on EKS, was not run" in rows["throughput_eks"].result
    assert rows["throughput_eks"].result.startswith("not run (")
    assert rr.TBD not in rows["throughput_eks"].result
    assert "Sustained throughput on EKS was not measured" in rows["throughput_eks"].note
    assert rows["eks_a"].result == rr.TBD  # no file in the fixture tree
    text = rr.results_md(list(rows.values()))
    assert "Parity on EKS, not a throughput claim" not in text  # only shown when measured


def test_the_cost_row_is_tbd_until_the_file_exists_and_never_estimates(tree: Path) -> None:
    rows = rows_by_key(tree)
    assert rows["cloud_cost"].result == rr.TBD and "$" not in rows["cloud_cost"].note
    write(
        tree,
        "results/M09/aws_cost.json",
        {"usage_usd_whole_account": 53.74, "credit_usd_whole_account": -53.74,
         "net_usd_whole_account": 0.0,
         "whole_account": {"periods": [{"start": "2026-11-21", "end": "2026-12-06"}],
                           "usd_usage_by_service": {"AWS Glue": 46.55}}},
    )  # fmt: skip
    got = rows_by_key(tree)["cloud_cost"].result
    assert "$53.74 gross usage" in got and "net $0.00" in got and "AWS Glue $46.55" in got


def test_the_readme_block_is_replaced_and_the_rest_is_untouched(tree: Path) -> None:
    files = rr.render(tree)
    new = files[tree / "README.md"]
    assert new.startswith("# Title\n\nIntro text that must survive.\n\n" + rr.START)
    assert new.endswith(rr.END + "\n\n## After\nText after the block, also untouched.\n")
    assert "old table" not in new and "bit-for-bit equal" in new
    assert new.count(rr.START) == new.count(rr.END) == 1


def test_a_readme_without_the_markers_is_an_error(tree: Path) -> None:
    (tree / "README.md").write_text("# no markers\n")
    with pytest.raises(SystemExit):
        rr.render(tree)


def test_every_row_has_a_result_a_method_and_a_link_or_a_reason(tree: Path) -> None:
    for row in rr.build_rows(rr.Results(tree)):
        assert row.result and row.spec.how
        if row.spec.files:
            assert all(f in rr._links(row, "") for f in map(lambda x: Path(x).name, row.spec.files))
        else:
            assert rr._links(row, "") == "none stored"


def test_two_renders_are_the_same_bytes_and_main_writes_them(tree: Path) -> None:
    assert rr.render(tree) == rr.render(tree)
    assert rr.main(["--root", str(tree), "--check"]) == 1  # nothing written yet
    assert rr.main(["--root", str(tree)]) == 0
    first = {p: p.read_text() for p in rr.render(tree)}
    assert rr.main(["--root", str(tree)]) == 0
    assert {p: p.read_text() for p in first} == first
    assert rr.main(["--root", str(tree), "--check"]) == 0


def test_links_are_relative_and_missing_files_are_not_linked(tree: Path) -> None:
    files = rr.render(tree)
    readme, md = files[tree / "README.md"], files[tree / "docs" / "results.md"]
    assert "[`parity.json`](results/M04/hi_small/parity.json)" in readme
    assert "[`parity.json`](../results/M04/hi_small/parity.json)" in md
    assert "`onboarding.json` (not written yet)" in readme


def test_the_real_repository_renders_twice_to_the_same_bytes() -> None:
    first = rr.render(rr.ROOT)
    assert first == rr.render(rr.ROOT)
    text = "\n".join(first.values())
    # a dollar figure may come only from the Cost Explorer file, never from a typed estimate
    rows = rr.build_rows(rr.Results(rr.ROOT))
    assert [r.spec.key for r in rows if "$" in r.result + r.note] in ([], ["cloud_cost"])
    assert text.count(rr.TBD) >= 1


def test_the_demo_row_reports_the_total_and_the_slowest_stage_and_is_tbd_until_it_runs(
    tree: Path,
) -> None:
    assert rows_by_key(tree)["demo"].result == rr.TBD
    write(
        tree,
        "results/M11/demo_timing.json",
        {"status": "ok", "total_seconds": 843.0, "budget_s": 1800,
         "stages": [{"stage": "lake", "seconds": 53.0}, {"stage": "model", "seconds": 657.0}]},
    )  # fmt: skip
    got = rows_by_key(tree)["demo"].result
    assert "14.1 min of a 30 min budget" in got and "slowest stage `model` 10.9 min" in got
    write(tree, "results/M11/demo_timing.json", {"status": "failed", "stages": []})
    assert rows_by_key(tree)["demo"].result == rr.TBD  # a failed run is not a timing


def matched_doc(m_tp: int, m_fp: int, b_tp: int, b_fp: int) -> dict:
    base = {"tp": b_tp, "fp": b_fp, "alerts": b_tp + b_fp, "alerts_per_day": 23.4, "recall": 0.0217}
    return {
        "slices": {"all_test": {
            "baseline": base,
            "at_matched_alerts": {"tp": m_tp, "fp": m_fp, "alerts": m_tp + m_fp, "recall": 0.138},
        }},
        "primary_validation_matched": {"threshold": 1.0, "all_test": {
            "baseline": base,
            "model": {"tp": 128, "fp": 0, "alerts": 128, "recall": 0.0712},
        }},
    }  # fmt: skip


def test_the_headline_ratios_are_computed_from_the_file_not_typed(tree: Path) -> None:
    write(tree, "results/M02/hi_small/matched_recall.json", matched_doc(249, 7, 39, 218))
    row = rows_by_key(tree)["matched_alerts"]
    assert "model 249 TP / 7 FP of 256 alerts vs rules 39 TP / 218 FP of 257" in row.result
    assert "6.4x the laundering caught, 97% fewer FPs" in row.result and "~23/day" in row.result
    assert "by at most 1 alert " in row.note
    write(tree, "results/M02/hi_small/matched_recall.json", matched_doc(100, 50, 40, 100))
    again = rows_by_key(tree)["matched_alerts"].result
    assert "2.5x the laundering caught, 50% fewer FPs" in again  # not the same text: it is computed


def test_the_validation_point_never_says_zero_false_positives(tree: Path) -> None:
    write(tree, "results/M02/hi_small/matched_recall.json", matched_doc(249, 7, 39, 218))
    row = rows_by_key(tree)["matched_validation"]
    assert "0 false positives" not in row.result + row.note and "Not equal recall" in row.result
    assert "128 scores exactly 1" in row.note
