"""M06 v2.1 / D26: account ids and bank codes are replaced by ACCT-n / BANK-k before any prompt.

The numbering is the order of first appearance in the sequence the caller passes (the evidence
builder passes: subject first, then the edges in event order, sender before receiver), so the same
case always gets the same aliases. The map stays in Postgres; only `restore` (the UI, M07) uses it.
"""

from __future__ import annotations

import json
import re

import pytest

from services.agent import aliasing

pytestmark = pytest.mark.unit

S, A, B, C = "0210:8000S1", "0210:8000A2", "0220:9000B3", "0305:7000C4"


def test_accounts_are_numbered_by_first_appearance_and_repeats_keep_their_alias():
    m = aliasing.build_alias_map([S, A, B, A, S, C])
    assert [m.account(k) for k in (S, A, B, C)] == ["ACCT-1", "ACCT-2", "ACCT-3", "ACCT-4"]


def test_banks_are_numbered_by_first_appearance_and_shared_by_their_accounts():
    m = aliasing.build_alias_map([S, B, A, C])  # banks seen: 0210, 0220, 0305
    assert m.bank_of(S) == "BANK-1" and m.bank_of(A) == "BANK-1"
    assert m.bank_of(B) == "BANK-2"
    assert m.bank_of(C) == "BANK-3"


def test_the_numbering_is_the_callers_order_and_nothing_else():
    first = aliasing.build_alias_map([S, A, B])
    again = aliasing.build_alias_map([S, A, B])
    swapped = aliasing.build_alias_map([A, S, B])
    assert first == again
    assert first.account(S) == "ACCT-1" and swapped.account(S) == "ACCT-2"


def test_an_alias_has_a_fixed_shape_and_carries_nothing_of_the_real_id():
    m = aliasing.build_alias_map([S, A, B, C])
    for key in (S, A, B, C):
        assert re.fullmatch(r"ACCT-\d+", m.account(key))
        assert re.fullmatch(r"BANK-\d+", m.bank_of(key))
        assert key.split(":")[1] not in m.account(key)
        assert key.split(":")[0] not in m.bank_of(key)


def test_the_bank_is_the_part_before_the_first_colon_only():
    assert aliasing.bank_code("0210:80:00") == "0210"
    with pytest.raises(ValueError, match="no bank"):
        aliasing.bank_code("8000S1")


def test_an_unknown_account_is_an_error_not_a_new_alias():
    m = aliasing.build_alias_map([S])
    with pytest.raises(KeyError):
        m.account(A)
    with pytest.raises(KeyError):
        m.bank_of(B)


def test_the_map_round_trips_through_json_and_keeps_the_real_ids_as_keys():
    m = aliasing.build_alias_map([S, A, B])
    doc = json.loads(json.dumps(m.to_json()))
    assert doc["accounts"][S] == "ACCT-1" and doc["banks"]["0220"] == "BANK-2"
    assert aliasing.AliasMap.from_json(doc) == m


def test_real_ids_come_back_from_aliases():
    m = aliasing.build_alias_map([S, A, B])
    assert m.real_account("ACCT-2") == A
    assert m.real_bank("BANK-2") == "0220"
    with pytest.raises(KeyError):
        m.real_account("ACCT-9")


def test_restore_maps_every_alias_in_a_text_and_leaves_unknown_ones():
    keys = [f"0210:80{i:02d}" for i in range(12)]  # ACCT-1 .. ACCT-12
    m = aliasing.build_alias_map(keys)
    text = "ACCT-1 paid ACCT-12 at BANK-1; ACCT-99 and BANK-7 are not in the map."
    out = m.restore(text)
    assert out == f"{keys[0]} paid {keys[11]} at 0210; ACCT-99 and BANK-7 are not in the map."


def test_restore_does_not_clobber_a_longer_alias_that_starts_like_a_shorter_one():
    keys = [f"0210:80{i:02d}" for i in range(10)]
    m = aliasing.build_alias_map(keys)
    assert m.restore("ACCT-10") == keys[9]
    assert m.restore("ACCT-1") == keys[0]
