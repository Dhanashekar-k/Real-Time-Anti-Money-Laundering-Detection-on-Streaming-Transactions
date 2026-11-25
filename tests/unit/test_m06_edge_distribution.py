"""Percentiles and the cap choice of the evidence edge cap (M06, D64)."""

from __future__ import annotations

import pytest

from eval import m06_edge_distribution as dist

pytestmark = pytest.mark.unit


def test_nearest_rank_percentile():
    xs = list(range(1, 101))  # 1..100
    assert dist.percentile(xs, 50) == 50
    assert dist.percentile(xs, 90) == 90
    assert dist.percentile(xs, 95) == 95
    assert dist.percentile(xs, 100) == 100


def test_percentile_of_an_unsorted_list_and_a_single_value():
    assert dist.percentile([9, 1, 5], 50) == 5
    assert dist.percentile([7], 90) == 7


def test_the_cap_is_the_p90_when_it_is_at_most_the_ceiling():
    xs = list(range(1, 101))
    choice = dist.choose_cap(xs, ceiling=150)
    assert choice.cap == 90 and not choice.hub


def test_a_p90_above_the_ceiling_is_flagged_as_a_hub_and_the_ceiling_is_kept():
    xs = [200] * 100
    choice = dist.choose_cap(xs, ceiling=150)
    assert choice.cap == 150 and choice.hub and choice.p90 == 200


def test_the_residual_truncation_rate_counts_cases_above_the_cap():
    xs = [10, 20, 30, 40, 50]
    assert dist.truncation_rate(xs, cap=30) == 2 / 5
    assert dist.truncation_rate(xs, cap=50) == 0
