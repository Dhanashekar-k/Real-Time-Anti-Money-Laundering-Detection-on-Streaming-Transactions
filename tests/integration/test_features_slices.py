"""Hot-account slicing (D79) must give EXACTLY the one-group oracle's output.

Property test: many seeded synthetic accounts with self-transfers, gaps longer than 7 days without
an IN leg, and equal timestamps on slice and day boundaries; 1-hour slices and a tiny `hot_legs`,
so almost every account is sliced. The sliced table must equal the unsliced one: same rows, same
NULLs, the same bits in every double. Two mutation tests show the property can fail: a look-back
that is one day too short, and a plan without the extra transactions, must both be caught.

Needs a JVM and Python workers that can import `features` (no compose stack: catalog=False).
"""

import random
import struct
from collections.abc import Iterable
from typing import Any

import pytest

from batch.spark import features
from features import spec

pytestmark = [pytest.mark.integration]

HOUR = 3_600_000
DAY = 86_400_000
T0 = 1662033600000  # 2022-09-01T12:00:00Z: neither slice- nor day-aligned
SLICE_DAYS = 1 / 24
HOT_LEGS = 12
SEEDS = range(60)


@pytest.fixture(scope="module")
def s() -> spec.Spec:
    return spec.load_spec()


@pytest.fixture(scope="module")
def sp():
    session = features.get_session("features-slices-test")
    yield session
    session.stop()


def _seed_rows(seed: int) -> list[dict[str, Any]]:
    """One seed = one small world of 6 accounts (its own key prefix), with a long quiet stretch."""
    rnd = random.Random(seed)
    banks = ["001", "002", "010"]
    accounts = [f"{banks[i % 3]}:s{seed}x{i}" for i in range(6)]
    focus = accounts[0]
    ts = T0 + rnd.randrange(HOUR)
    no_in_for = 0  # transactions during which the focus account receives nothing
    rows = []
    for _ in range(rnd.randint(90, 170)):
        mode = rnd.random()
        if mode < 0.10:
            ts = ts - ts % HOUR + HOUR  # exactly on a 1-hour slice boundary
        elif mode < 0.14:
            ts = ts - ts % DAY + DAY  # exactly on a day boundary
        elif mode < 0.26:
            pass  # a tie: the same timestamp as the last one
        elif mode < 0.31:
            ts += rnd.choice([8, 9, 10, 12]) * DAY + rnd.randrange(HOUR)  # a gap over 7 days
            no_in_for = rnd.randint(4, 20)
        elif mode < 0.50:
            ts += rnd.randrange(1, 4) * HOUR
        else:
            ts += rnd.randrange(0, 45) * 60_000
        sender = focus if rnd.random() < 0.5 else rnd.choice(accounts)
        if rnd.random() < 0.08:
            receiver = sender  # a self-transfer
        else:
            receiver = rnd.choice(accounts)
            while no_in_for > 0 and receiver == focus and sender != focus:
                receiver = rnd.choice(accounts)
        no_in_for = max(0, no_in_for - 1)
        pay = rnd.choice(["USD", "EUR", "JPY"])
        recv = pay if rnd.random() < 0.9 else rnd.choice(["USD", "EUR", "JPY"])
        cents = 0 if rnd.random() < 0.05 else int(10 ** rnd.uniform(0, 6))
        rows.append(
            {
                "event_ts_ms": ts,
                "sender_bank": sender.split(":")[0],
                "sender_key": sender,
                "receiver_bank": receiver.split(":")[0],
                "receiver_key": receiver,
                "amount_paid_usd_cents": cents,
                "amount_received_usd_cents": cents if recv == pay else int(cents * 0.9),
                "payment_currency": pay,
                "receiving_currency": recv,
                "payment_format": rnd.choice(["ACH", "WIRE", "CASH", "CHEQUE", "BITCOIN"]),
            }
        )
    return rows


def stress_rows(seeds: Iterable[int]) -> list[dict[str, Any]]:
    """All seeds in one table; `tx_id` = rank in (event_ts_ms, seed, source order), as in M1."""
    tagged = [
        (r["event_ts_ms"], seed, i, r) for seed in seeds for i, r in enumerate(_seed_rows(seed))
    ]
    tagged.sort(key=lambda x: x[:3])
    return [{**r, "tx_id": n} for n, (_, _, _, r) in enumerate(tagged, start=1)]


def _bits(value: Any) -> Any:
    """A double compared by its bit pattern (so -0.0 != 0.0 and NaN == NaN); the rest as is."""
    if isinstance(value, float):
        return ("f", struct.pack(">d", value))
    return (type(value).__name__, value)


def _table(df) -> dict[int, tuple]:
    rows = df.collect()
    columns = df.columns
    return {r["tx_id"]: tuple(_bits(r[c]) for c in columns) for r in rows}


def _first_difference(a: dict, b: dict, columns: list[str]) -> str | None:
    if set(a) != set(b):
        return f"tx_id sets differ: {sorted(set(a) ^ set(b))[:5]}"
    for tx_id in sorted(a):
        if a[tx_id] != b[tx_id]:
            bad = [c for c, x, y in zip(columns, a[tx_id], b[tx_id], strict=True) if x != y]
            return f"tx_id {tx_id}: columns {bad[:6]}: {a[tx_id]} != {b[tx_id]}"
    return None


@pytest.fixture(scope="module")
def world(sp, s: spec.Spec):
    rows = stress_rows(SEEDS)
    raw = features.raw_frame_from_rows(sp, rows)
    unsliced = features.compute_features(raw, s, hot_legs=None)
    return rows, raw, _table(unsliced), unsliced.columns


def _sliced(raw, s: spec.Spec) -> tuple[dict, list[str]]:
    df = features.compute_features(raw, s, hot_legs=HOT_LEGS, slice_days=SLICE_DAYS)
    return _table(df), df.columns


def test_the_stress_table_hits_the_cases_it_is_meant_to(sp, s: spec.Spec, world) -> None:
    rows, raw, _, _ = world
    legs = features.legs_df(raw.select(*features.RAW_COLUMNS))
    hot = features.hot_accounts(legs, HOT_LEGS)
    assert len(hot) > 100  # most accounts are sliced
    assert any(r["sender_key"] == r["receiver_key"] for r in rows)  # self-transfers
    stamps = [r["event_ts_ms"] for r in rows]
    assert any(t % HOUR == 0 for t in stamps)  # on a slice boundary
    assert any(t % DAY == 0 for t in stamps)  # on a day boundary
    assert len(stamps) != len(set(stamps))  # ties
    hot_df = legs.where(legs["account_key"].isin(hot))
    pairs, extras = features._slice_plan(hot_df, round(SLICE_DAYS * DAY), s)
    assert len(pairs) > 1000
    per_pair: dict[tuple, int] = {}
    for a, k, _tx, _start in extras:
        per_pair[(a, k)] = per_pair.get((a, k), 0) + 1
    assert any(n == 2 for n in per_pair.values()), "no slice needed a last-IN transaction"


def test_sliced_output_equals_the_one_group_oracle_bit_for_bit(sp, s: spec.Spec, world) -> None:
    _, raw, expected, columns = world
    got, got_columns = _sliced(raw, s)
    assert got_columns == columns
    assert _first_difference(got, expected, columns) is None
    assert len(got) == len(expected)


def test_a_look_back_shorter_than_the_largest_window_is_caught(
    sp, s: spec.Spec, world, monkeypatch
) -> None:
    _, raw, expected, columns = world
    real_halo = features.halo_ms
    monkeypatch.setattr(features, "halo_ms", lambda sp_: real_halo(sp_) - 2 * DAY)
    got, _ = _sliced(raw, s)
    assert _first_difference(got, expected, columns) is not None


def test_a_plan_without_the_extra_transactions_is_caught(
    sp, s: spec.Spec, world, monkeypatch
) -> None:
    _, raw, expected, columns = world
    real = features._slice_plan

    def no_extras(hot, slice_ms, spec_):
        pairs, _ = real(hot, slice_ms, spec_)
        return pairs, [("none", 0, 0, 0)]

    monkeypatch.setattr(features, "_slice_plan", no_extras)
    got, _ = _sliced(raw, s)
    assert _first_difference(got, expected, columns) is not None


def test_the_plan_runs_the_oracle_once_per_path(sp, s: spec.Spec, world) -> None:
    """One FlatMapGroupsInPandas for the one-group path, one more for the slices (it was one per
    role: 2 with no hot account at all)."""
    _, raw, _, _ = world
    plain = features.compute_features(raw, s, hot_legs=None)
    assert plain._jdf.queryExecution().executedPlan().toString().count("FlatMapGroupsInPandas") == 1
    sliced = features.compute_features(raw, s, hot_legs=HOT_LEGS, slice_days=SLICE_DAYS)
    assert (
        sliced._jdf.queryExecution().executedPlan().toString().count("FlatMapGroupsInPandas") == 2
    )
