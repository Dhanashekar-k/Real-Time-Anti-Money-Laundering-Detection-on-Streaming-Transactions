"""eval/m05_isolation.py: the counts in isolation.json come from the test file and the notice."""

from pathlib import Path

import pytest

from eval import m05_isolation as iso

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]


def test_the_real_test_file_numbers_its_checks_1_to_28_and_reports_that_count():
    text = (ROOT / "contracts" / "rls_isolation_test.sql").read_text()
    assert iso.count_checks(text) == 28
    assert {int(t[1:]) for t in iso._CHECK_ID.findall(text)} == set(range(1, 29))
    assert "all 28 checks passed" in text


def test_a_check_id_is_counted_once_however_often_it_appears():
    assert iso.count_checks("RAISE EXCEPTION 'T1 a'; RAISE EXCEPTION 'T1 b'; 'T2 c'") == 2


def test_the_notice_count_is_read_not_assumed():
    assert iso.parse_notice("rls_isolation_test: all 11 checks passed") == 11
    assert iso.parse_notice("rls_isolation_test: all 7 checks passed") == 7
    assert iso.parse_notice("something else") is None
