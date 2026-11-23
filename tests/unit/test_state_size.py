"""M04 P1(c): the state-size statistic (eval/m04_state_size.py) on hand-made legs.

Two quantities are counted at a moment t: the STRICT window (entries with ts > t - 72 h, what the
features need) and the LAZY retention of the designed job (an account's entries are evicted only
when it next has a leg, and cleared by a timer 72 h after its last activity, so a quiet account
still holds everything from the 72 h before its LAST leg). The lazy count is never below the strict
one; the preflight sizes the heap from the lazy one.
"""

import numpy as np

from eval.m04_state_size import state_at

H = 3_600_000
W = 72 * H


def _state(ts: list[int], sender: list[int], receiver: list[int], i: int, lazy: bool) -> dict:
    return state_at(
        np.array(ts, dtype=np.int64),
        np.array(sender, dtype=np.int64),
        np.array(receiver, dtype=np.int64),
        n_accounts=10,
        i=i,
        window_ms=W,
        lazy=lazy,
    )


def test_strict_counts_both_legs_of_every_transaction_in_the_window() -> None:
    # three transactions 0->1, 0->2, 3->0 inside the window
    s = _state([0, H, 2 * H], [0, 0, 3], [1, 2, 0], i=2, lazy=False)
    assert s["legs"] == 6
    assert s["active_accounts"] == 4
    assert s["max_entries_one_account"] == 3  # account 0: two OUT legs and one IN leg


def test_strict_window_start_is_exclusive() -> None:
    # at t = W the entry at ts = 0 is exactly W old: out of the window (ts > t - W is false)
    s = _state([0, W], [0, 5], [1, 6], i=1, lazy=False)
    assert s["legs"] == 2  # only the second transaction's two legs


def test_distinct_counterparties_are_per_account_and_direction() -> None:
    # 0->1 twice and 0->2 once: account 0 has OUT counterparties {1, 2} = 2 distinct;
    # accounts 1 and 2 each have one IN counterparty (0). Total distinct triples = 2 + 1 + 1 = 4.
    s = _state([0, 1, 2], [0, 0, 0], [1, 1, 2], i=2, lazy=False)
    assert s["distinct_triples"] == 4
    assert s["multiset_elements"] == 6


def test_a_self_transfer_adds_entries_but_no_counterparty() -> None:
    s = _state([0], [7], [7], i=0, lazy=False)
    assert s["legs"] == 2
    assert s["multiset_elements"] == 0
    assert s["distinct_triples"] == 0


def test_lazy_keeps_a_quiet_accounts_older_entries() -> None:
    # Account 0 sends at 0 h and again at 60 h, then accounts 9 -> 8 act at 100 h.
    # Strict at t = 100 h: window (28 h, 100 h] holds the 60 h transaction (2 legs) and the 100 h
    # one (2 legs) = 4 legs.
    # Lazy at t = 100 h: account 0 is alive (last leg 60 h, its timer fires at 132 h) and its 0 h
    # entry is within 72 h of that last leg (0 > 60 h - 72 h), so it is still held: account 0 holds
    # 2 legs, account 2 (receiver at 60 h) 1, accounts 9 and 8 one each = 5. Account 1's only leg
    # is at 0 h: its cleanup timer fired at 72 h, so it holds nothing.
    ts = [0, 60 * H, 100 * H]
    strict = _state(ts, [0, 0, 9], [1, 2, 8], i=2, lazy=False)
    lazy = _state(ts, [0, 0, 9], [1, 2, 8], i=2, lazy=True)
    assert strict["legs"] == 4
    assert lazy["legs"] == 5
    assert lazy["legs"] >= strict["legs"]


def test_lazy_drops_an_account_after_its_cleanup_timer() -> None:
    # Account 0's only activity is at 0 h. At t = 80 h its cleanup timer (72 h after the last leg)
    # has fired, so the lazy state no longer holds it; the strict window does not either.
    ts = [0, 80 * H]
    lazy = _state(ts, [0, 5], [1, 6], i=1, lazy=True)
    assert lazy["legs"] == 2
    assert lazy["active_accounts"] == 2


def test_lazy_is_never_below_strict() -> None:
    rng = np.random.default_rng(3)
    ts = np.sort(rng.integers(0, 200 * H, size=400)).tolist()
    sender = rng.integers(0, 10, size=400).tolist()
    receiver = rng.integers(0, 10, size=400).tolist()
    for i in (50, 150, 399):
        assert (
            _state(ts, sender, receiver, i, True)["legs"]
            >= _state(ts, sender, receiver, i, False)["legs"]
        )
