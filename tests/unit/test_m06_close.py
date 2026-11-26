"""The pure parts of the M06 close checks."""

from __future__ import annotations

import pytest

from eval import m06_close

pytestmark = pytest.mark.unit


def test_account_ids_are_found_as_whole_tokens_only():
    ids = m06_close.account_ids(["70:8000EBD30", "11:100428660"])
    assert ids == {"8000EBD30", "100428660"}
    text = '{"a": "70:8000EBD30", "usd": 11004286601, "sha": "ab8000EBD30cd"}'
    assert m06_close.found(ids, text) == {"8000EBD30"}
    assert m06_close.found(ids, "ACCT-1 paid ACCT-2 100428.66") == set()


def test_a_junit_report_gives_counts_and_the_first_failure():
    xml = (
        '<testsuites><testsuite tests="3" failures="1" errors="0" skipped="1">'
        '<testcase classname="t.a" name="ok"/>'
        '<testcase classname="t.a" name="bad"><failure message="assert 1 == 2">tb\n'
        "tests/a.py:7: AssertionError</failure></testcase>"
        '<testcase classname="t.a" name="no"><skipped/></testcase>'
        "</testsuite></testsuites>"
    )
    got = m06_close.junit_counts(xml)
    assert (got["tests"], got["passed"], got["failed"], got["skipped"]) == (3, 1, 1, 1)
    assert got["first_failure"]["test"] == "t.a::bad"
    assert got["first_failure"]["at"] == "tests/a.py:7: AssertionError"


def test_a_status_needs_every_check():
    assert m06_close.status({"a": True, "b": True}) == "PASS"
    assert m06_close.status({"a": True, "b": False}) == "FAIL"
    assert m06_close.status({}) == "NOT RUN"
