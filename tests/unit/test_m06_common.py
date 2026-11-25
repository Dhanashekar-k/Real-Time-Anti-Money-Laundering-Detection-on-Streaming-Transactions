"""The names of the M06 eval databases and result files, per split (D61).

The test period keeps its original names; the validation period (the smoke and prompt tuning use
it, so the prompt-freeze hold-out stays clean) gets its own database and `_val` result files.
"""

from __future__ import annotations

import pytest

from eval import m06_common

pytestmark = pytest.mark.unit


def test_the_test_period_keeps_its_original_database_name():
    assert m06_common.case_db_name("hi_small") == "aml_m06_hi_small"
    assert m06_common.case_db_name("hi_small", "test") == "aml_m06_hi_small"


def test_the_val_period_has_its_own_database():
    assert m06_common.case_db_name("hi_small", "val") == "aml_m06_hi_small_val"


def test_result_files_get_a_val_suffix_only_for_val():
    assert m06_common.result_name("offline_volume", "test") == "offline_volume.json"
    assert m06_common.result_name("offline_volume", "val") == "offline_volume_val.json"


def test_an_unknown_split_is_refused():
    with pytest.raises(ValueError):
        m06_common.case_db_name("hi_small", "train")


def test_the_period_bounds_follow_the_split_file():
    split = {"t1_ms": 100, "t2_ms": 200}
    assert m06_common.period_bounds_ms(split, "val") == (100, 200)
    assert m06_common.period_bounds_ms(split, "test") == (200, None)
