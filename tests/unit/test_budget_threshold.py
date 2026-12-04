"""`ops.budget_threshold` pure parts (M10 A4): per-owner budget rule and its owners-2 control."""

import numpy as np
import pytest

from ml import thresholds
from ops import budget_threshold as bt

pytestmark = pytest.mark.unit

DAY = 86_400_000


def data(n: int = 3000):
    rng = np.random.default_rng(0)
    score = rng.random(n)
    ts = (np.arange(n) % 3) * DAY + 1000
    banks = np.array(["A", "B", "C"])[rng.integers(0, 3, n)]
    return banks.tolist(), score, ts


def test_each_owner_gets_the_m02_budget_rule_on_its_own_rows() -> None:
    banks, score, ts = data()
    got = bt.budget_by_owner(banks, score, ts, k_per_day=20)
    assert sorted(got) == ["A", "B", "C"]
    for bank in "ABC":
        mask = np.asarray(banks) == bank
        want = thresholds.budget(score[mask], ts[mask], 20)
        assert got[bank]["budget"]["threshold"] == want["threshold"]
        assert got[bank]["budget"]["alerts"] <= 60  # 20 a day over 3 days
        assert got[bank]["budget"]["val_rows"] == int(mask.sum())
    assert sum(b["budget"]["val_share"] for b in got.values()) == pytest.approx(1.0)


def test_a_bank_with_fewer_rows_gets_a_lower_threshold_for_the_same_budget() -> None:
    banks, score, ts = data(6000)
    banks = ["A" if i % 5 == 0 else "B" for i in range(len(banks))]  # A has a fifth of the rows
    got = bt.budget_by_owner(banks, score, ts, k_per_day=100)
    assert got["A"]["budget"]["threshold"] < got["B"]["budget"]["threshold"]


def test_the_control_compares_with_the_committed_thresholds() -> None:
    banks, score, ts = data()
    recomputed = bt.budget_by_owner(banks, score, ts, 20)
    doc = {
        "banks": {
            b: {"budget": {"threshold": v["budget"]["threshold"]}} for b, v in recomputed.items()
        }
    }
    assert bt.compare_with_config(recomputed, doc)["matches"] is True
    doc["banks"]["B"]["budget"]["threshold"] += 1e-6
    res = bt.compare_with_config(recomputed, doc)
    assert res["matches"] is False and res["max_abs_diff"] == pytest.approx(1e-6, rel=1e-3)
