"""The replay-time owner rule (D87 b): the same hash as the lake's, modulo 2 or 3."""

import hashlib
from collections import Counter

import pytest

from batch.spark import common
from stream.replayer import owners

pytestmark = pytest.mark.unit

CODES = [str(n) for n in range(0, 6000)] + [f"{n:05X}" for n in range(0, 2000)]


def test_modulo_two_is_the_lake_rule_for_thousands_of_bank_codes() -> None:
    for code in CODES:
        assert owners.owner_bank_id(code, 2) == common.owner_bank_id(code)


def test_modulo_three_is_the_same_digit_modulo_three() -> None:
    for code in CODES[:500]:
        digit = int(hashlib.md5(code.encode()).hexdigest()[-1], 16)  # noqa: S324
        assert owners.owner_bank_id(code, 3) == "ABC"[digit % 3]


def test_three_owners_use_all_three_banks_and_are_roughly_even() -> None:
    counts = Counter(owners.owner_bank_id(c, 3) for c in CODES)
    assert set(counts) == {"A", "B", "C"}
    assert min(counts.values()) > 0.25 * len(CODES)


def test_only_two_or_three_owners_are_supported() -> None:
    for n in (1, 4, 0):
        with pytest.raises(ValueError):
            owners.owner_bank_id("10", n)
        with pytest.raises(ValueError):
            owners.bank_names(n)
    assert owners.bank_names(2) == ("A", "B") and owners.bank_names(3) == ("A", "B", "C")
