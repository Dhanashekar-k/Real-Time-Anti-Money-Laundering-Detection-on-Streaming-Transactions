"""P2-B00: planning/v2/tools/claims_extract.py reads the result files and reproduces values that
docs/results.md prints, finds the labels that are missing, and says "source not found" for a
missing file.

The tool is a standard-library script (run with `python3 -I`); it is loaded here by path.
"""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
TOOL = ROOT / "planning" / "v2" / "tools" / "claims_extract.py"


def _load():
    spec = importlib.util.spec_from_file_location("claims_extract", TOOL)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules["claims_extract"] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def claims():
    mod = _load()
    return {c.id: c for c in mod.run(ROOT)}


def test_reproduces_the_parity_row_of_results_md(claims):
    """docs/results.md: '100.0% of 5,078,345 rows bit-for-bit equal; 0 missing, 0 extra'."""
    c = claims["PAR-1"]
    assert c.numerator == c.denominator == "5,078,345"
    assert "missing 0, extra 0, duplicate rows 0" in c.condition
    assert all(p["found"] for p in c.published), c.published
    assert c.recomputed and all(r["same"] for r in c.recomputed)


def test_reproduces_the_isolation_and_fault_run_rows(claims):
    """docs/results.md: '20/20 negative controls caught', '32/32 checks', '20/20 runs passed'."""
    rls = claims["RLS-1"]
    assert rls.value == "32/32 checks passed; 20/20 negative controls caught"
    fault = claims["EO-2"]
    assert fault.numerator == "20 runs passed" and fault.denominator == "20 runs"
    assert "lost 0, extra 0, duplicate cases 0, score mismatches 0" in fault.value
    assert "408" in fault.condition


def test_reproduces_the_frozen_threshold_f1_from_raw_counts(claims):
    """F1 0.587 on HI-Large is recomputed from tp/fp/fn, not read: 2tp / (2tp + fp + fn)."""
    c = claims["DET-4"]
    assert "HI-Large tail-free F1 0.587" in c.value
    assert "22,176 TP, 6,303 FP, 24,855 FN" in c.numerator
    assert any(r["what"] == "HI-Large model F1 from tp/fp/fn" and r["same"] for r in c.recomputed)
    assert all(p["found"] for p in c.published)


def test_finds_the_unlabelled_all_test_values(claims):
    """The HI-Small F1 row prints the all-test value under a rule that says tail-free."""
    c = claims["DET-5"]
    assert "all-test F1 0.631" in c.value and "tail-free F1 0.488" in c.value
    assert any("ALL-TEST" in x for x in c.differences)
    assert any("all-test" in x for x in claims["DET-3"].differences)


def test_every_topic_of_the_packet_has_a_row(claims):
    topics = " ".join(c.topic for c in claims.values()).lower()
    for needle in (
        "latency",
        "parity",
        "exactly-once",
        "fault",
        "unaccounted",
        "row-level",
        "onboarding",
        "detection",
        "llm",
        "promotion gate",
        "drift",
        "injection",
        "throughput",
    ):
        assert needle in topics, needle


def test_a_missing_source_is_reported_not_invented(tmp_path):
    mod = _load()
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs" / "results.md").write_text("# empty\n")
    out = mod.run(tmp_path)
    assert out and all(c.value == mod.NOT_FOUND for c in out), [
        c.id for c in out if c.value != mod.NOT_FOUND
    ]
    assert all(c.missing or not c.sources for c in out)  # ONB-3 names no file at all
    assert not any(c.recomputed for c in out)


def test_latency_row_states_its_condition_and_where_each_part_comes_from(claims):
    c = claims["LAT-1"]
    assert "3,600 msg/s" in c.condition
    assert "120 s" in c.condition and "JobConfig.java" in c.condition
    assert "not in results/" in c.condition  # the replay-speed multiple is not a stored measurement
    assert not c.recomputed  # per-alert latencies are not stored


def test_runs_isolated_and_reads_nothing_under_data(tmp_path):
    """`python3 -I` works, and the text of the tool never opens data/."""
    src = TOOL.read_text()
    assert '"data/' not in src and "'data/" not in src
    res = subprocess.run(
        [sys.executable, "-I", str(TOOL), "--json", "--root", str(ROOT)],
        capture_output=True,
        text=True,
        check=True,
    )
    rows = json.loads(res.stdout)
    assert {r["id"] for r in rows} >= {"LAT-1", "PAR-1", "DET-3", "GATE-1"}
