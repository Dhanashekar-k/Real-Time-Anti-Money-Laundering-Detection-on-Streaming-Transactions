"""Slicing pieces that need no Spark session (D79); the exactness property is in
tests/integration/test_features_slices.py."""

import dataclasses

import pandas as pd
import pytest

from batch.spark import features
from features import reference
from features.spec import load_spec

DAY = 86_400_000


def test_the_look_back_comes_from_the_spec_not_from_a_constant() -> None:
    s = load_spec()
    assert features.halo_ms(s) == max(s.window_ms[w] for w in s.default_windows) + DAY
    wider = dataclasses.replace(s, window_ms={**s.window_ms, "72h": 5 * DAY})
    assert features.halo_ms(wider) == 6 * DAY
    # a window that is not a default one does not count
    seven_days = dataclasses.replace(s, window_ms={**s.window_ms, "7d": 30 * DAY})
    assert features.halo_ms(seven_days) == features.halo_ms(s)


def _legs(rows: list[tuple[int, int, str]]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "tx_id": [r[0] for r in rows],
            "event_ts_ms": [r[1] for r in rows],
            "direction": [r[2] for r in rows],
            "counterparty_key": "001:x",
            "amount_usd_cents": 100,
            "payment_currency": "USD",
            "receiving_currency": "USD",
            "payment_format": "ACH",
        }
    )


def test_a_slice_returns_exactly_its_own_legs() -> None:
    s = load_spec()
    legs = _legs([(1, 0, "OUT"), (2, 50, "IN"), (3, 150, "OUT"), (4, 160, "IN")])
    out = features._account_slice(legs, slice_ms=100, slice_id=1, spec=s)
    assert sorted(zip(out["tx_id"], out["role"], strict=True)) == [(3, "S"), (4, "R")]
    whole = reference.compute_account_legs(legs, s)
    pd.testing.assert_frame_equal(
        out, whole[whole["tx_id"].isin([3, 4])].reset_index(drop=True), check_exact=True
    )


def test_a_transaction_split_over_two_slices_is_refused() -> None:
    s = load_spec()
    legs = _legs([(1, 99, "OUT"), (1, 100, "IN")])  # one tx_id at two timestamps
    with pytest.raises(RuntimeError, match="two slices"):
        features._account_slice(legs, slice_ms=100, slice_id=0, spec=s)
