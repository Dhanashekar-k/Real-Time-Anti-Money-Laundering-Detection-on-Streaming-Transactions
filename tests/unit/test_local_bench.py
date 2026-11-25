"""eval/m04_local_bench.py: reading a rung of the sustained-rate ladder (M04 local_bench.json).

"Sustained" means the job keeps up with the offered rate, so the backlog (messages on tx.canonical
that the source has not yet emitted) does not grow. These tests pin how that is decided.
"""

import pytest

from eval import m04_local_bench as B

pytestmark = pytest.mark.unit


def samples(offered: float, consumed: float, seconds: int = 240, step: int = 5) -> list[dict]:
    """`offered` msgs/s arrive, the source emits `consumed` msgs/s (backlog starts at 0)."""
    out = []
    for t in range(0, seconds + 1, step):
        arrived = int(offered * t)
        out.append({"t": float(t), "canonical": arrived, "source": min(arrived, int(consumed * t))})
    return out


def test_a_job_that_keeps_up_has_a_flat_backlog():
    r = B.classify(samples(offered=2000, consumed=2500), offered=2000)
    assert r["flat"] is True and abs(r["lag_slope_msgs_per_s2"]) < 1.0


def test_a_job_that_falls_behind_has_a_growing_backlog():
    r = B.classify(samples(offered=3000, consumed=2000), offered=3000)
    assert r["flat"] is False and r["lag_slope_msgs_per_s2"] > 900  # about 1000 msgs/s of backlog


def test_a_small_steady_backlog_is_still_flat():
    pts = [
        {"t": float(t), "canonical": 2000 * t, "source": max(0, 2000 * t - 4000)}
        for t in range(0, 241, 5)
    ]
    assert B.classify(pts, offered=2000)["flat"] is True  # constant 4,000 behind, not growing


def test_the_rate_is_measured_over_the_second_half_only():
    # the first half is a warm-up at half speed, the second half is at full speed
    pts = []
    src = 0
    for t in range(0, 241, 5):
        src += 1000 * 5 if t <= 120 else 2000 * 5
        pts.append({"t": float(t), "canonical": 2000 * t, "source": src})
    r = B.classify(pts, offered=2000)
    assert r["source_msgs_per_s_second_half"] == pytest.approx(2000, rel=0.02)


def test_a_generator_that_cannot_hold_the_offered_rate_makes_the_rung_invalid():
    r = B.classify(
        samples(offered=1000, consumed=5000), offered=2000
    )  # only 1,000/s reached the topic
    assert r["generator_kept_up"] is False and r["flat"] is None


def test_a_counter_that_is_never_readable_is_not_read_as_zero():
    pts = [{"t": float(t), "canonical": 2000 * t, "source": None} for t in range(0, 241, 5)]
    r = B.classify(pts, offered=2000)
    assert r["flat"] is None and "never readable" in r["why_undecided"]


def test_leading_unreadable_samples_are_dropped_but_a_later_gap_makes_it_undecided():
    good = samples(offered=2000, consumed=2500, seconds=300)
    lead = [{**s, "source": None} for s in good[:4]] + good[4:]
    assert B.classify(lead, offered=2000)["flat"] is True
    gap = good[:30] + [{**good[30], "source": None}] + good[31:]
    r = B.classify(gap, offered=2000)
    assert r["flat"] is None and "unreadable during" in r["why_undecided"]


def test_the_committed_offsets_can_be_the_consumed_counter():
    pts = [
        {"t": float(t), "canonical": 2000 * t, "source": None, "committed": int(2000 * t) - 9000}
        for t in range(0, 241, 5)
    ]
    r = B.classify(pts, offered=2000, consumed_key="committed")
    assert r["flat"] is True and r["lag_end"] == 9000


def test_too_few_points_is_undecided_not_flat():
    r = B.classify(samples(2000, 2500, seconds=20), offered=2000)
    assert r["flat"] is None


def test_sustained_is_the_highest_flat_rung_before_the_first_that_is_not():
    rungs = [
        {"offered": 1000, "flat": True},
        {"offered": 2000, "flat": True},
        {"offered": 3000, "flat": False},
        {"offered": 4000, "flat": True},  # a lucky rung after a failure does not count
    ]
    assert B.sustained(rungs)["offered"] == 2000


def test_no_flat_rung_means_no_sustained_rate():
    assert B.sustained([{"offered": 1000, "flat": False}]) is None
