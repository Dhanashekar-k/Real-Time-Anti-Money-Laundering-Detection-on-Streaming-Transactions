"""eval/m05_isolation.py: the counts in isolation.json come from the test file and the notice."""

from pathlib import Path

import pytest

from eval import m05_isolation as iso

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]


def test_the_real_test_file_numbers_its_checks_1_to_32_and_reports_that_count():
    text = (ROOT / "contracts" / "rls_isolation_test.sql").read_text()
    assert iso.count_checks(text) == 32
    assert {int(t[1:]) for t in iso._CHECK_ID.findall(text)} == set(range(1, 33))
    assert "all 32 checks passed" in text


def test_a_check_id_is_counted_once_however_often_it_appears():
    assert iso.count_checks("RAISE EXCEPTION 'T1 a'; RAISE EXCEPTION 'T1 b'; 'T2 c'") == 2


def test_the_notice_count_is_read_not_assumed():
    assert iso.parse_notice("rls_isolation_test: all 11 checks passed") == 11
    assert iso.parse_notice("rls_isolation_test: all 7 checks passed") == 7
    assert iso.parse_notice("something else") is None


def test_the_contract_file_is_one_transaction():
    """`psql -f` runs each statement on its own: a migration that fails half-way would otherwise
    leave the maker-checker constraint dropped and not re-added."""
    lines = [
        line.strip()
        for line in (ROOT / "contracts" / "postgres_schema.sql").read_text().splitlines()
        if line.strip() and not line.strip().startswith("--")
    ]
    assert lines[0] == "BEGIN;" and lines[-1] == "COMMIT;"


def test_every_new_check_has_a_broken_rule_that_it_must_catch():
    checks = {expected for _, expected in iso.CONTROLS_2_3.values()}
    # T12, T22 and T24 have none: they are what must still be allowed, or plain bank isolation
    needed = {13, 14, 15, 16, 17, 18, 19, 20, 21, 23, 25, 26, 27, 28, 29, 30, 31, 32}
    assert {f"T{n}" for n in needed} <= checks
