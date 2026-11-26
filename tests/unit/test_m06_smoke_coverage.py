"""How much of a case's TRUE pattern instance the evidence shows, and why the rest is missing.

Eval-only (it is handed the instance's transactions, which come from the pattern file).
"""

from __future__ import annotations

import pytest

from eval import m06_smoke_coverage as cov

pytestmark = pytest.mark.unit

H = 3_600_000


def test_each_instance_transaction_gets_exactly_one_reason():
    as_of_ts = 1000 * H
    instance = [
        (1, as_of_ts - H),  # shown
        (2, as_of_ts - H),  # in the neighbourhood, dropped by the cap
        (3, as_of_ts - 72 * H),  # the window is (as_of - 72 h, as_of]: exactly 72 h old is out
        (4, as_of_ts - 71 * H),  # in time but not in the 2-hop neighbourhood
        (11, as_of_ts),  # after the alerted transaction (same minute, later tx_id)
        (12, as_of_ts + H),  # after the alert
    ]
    got = cov.classify(
        instance, as_of_tx_id=10, as_of_ts_ms=as_of_ts, window_ms=72 * H, found={1, 2}, kept={1}
    )
    assert got == {
        "in_evidence": 1,
        "cut_by_cap": 1,
        "before_window": 1,
        "beyond_two_hops": 1,
        "after_cutoff": 2,
    }


def test_the_summary_pools_the_transactions_and_counts_whole_instances():
    def row(label, **reasons):
        return {"label": label, "reasons": reasons, "alerted_in_instance": 1}

    rows = [
        row("CYCLE", in_evidence=3, after_cutoff=1),
        row("CYCLE", in_evidence=4),
        row("STACK", in_evidence=1, before_window=3),
    ]
    s = cov.summarise(rows)
    assert s["CYCLE"]["cases"] == 2 and s["CYCLE"]["instance_tx"] == 8
    assert s["CYCLE"]["share_of_instance_tx_shown"] == 7 / 8
    assert s["CYCLE"]["cases_whole_instance_shown"] == 1
    assert s["CYCLE"]["cases_only_alerted_tx_shown"] == 0
    assert s["STACK"]["cases_only_alerted_tx_shown"] == 1
    assert s["STACK"]["tx_by_reason"]["before_window"] == 3
    assert s["ALL"]["cases"] == 3 and s["ALL"]["instance_tx"] == 12
    assert s["ALL"]["median_case_share_shown"] == 0.75
