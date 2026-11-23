"""M04 P1(a): the per-partition event-time skew statistic (eval/m04_skew.py).

The preflight's numbers decide the watermark strategy, so the statistic is tested on hand-made
partitions whose answers can be counted by eye. A record is "inverted" when its event time is below
the largest event time already seen in its partition (the quantity Flink's bounded-out-of-orderness
watermark is built from). Its "lag" is that largest value minus its own.
"""

from eval.m04_skew import (
    lag_by_event_hour,
    percentile_nearest_rank,
    skew_over_partitions,
    skew_stats,
)

MIN = 60_000
HOUR = 3_600_000


def test_monotone_partition_has_no_inversions() -> None:
    out = skew_stats([(1000, "A"), (1000, "B"), (2000, "A"), (5000, "B")])
    assert out["messages"] == 4
    assert out["inversions"] == 0
    assert out["max_lag_ms"] == 0
    assert out["p99_lag_ms"] is None
    assert out["max_backward_step_ms"] == 0
    assert out["late_at_ooo_ms"] == {"0": 0, "120000": 0, "600000": 0, "3600000": 0}
    assert out["by_pair"] == {}


def test_equal_timestamps_are_not_inversions() -> None:
    assert skew_stats([(5, "A"), (5, "B"), (5, "A")])["inversions"] == 0


def test_one_inversion_counts_and_measures_the_lag() -> None:
    # 10 min then 7 min: one record 3 min behind the largest seen.
    out = skew_stats([(10 * MIN, "A"), (7 * MIN, "A"), (11 * MIN, "A")])
    assert out["inversions"] == 1
    assert out["max_lag_ms"] == 3 * MIN
    assert out["p99_lag_ms"] == 3 * MIN
    assert out["max_backward_step_ms"] == 3 * MIN
    assert out["late_at_ooo_ms"]["0"] == 1
    assert out["late_at_ooo_ms"]["120000"] == 1  # 3 min > 2 min bound
    assert out["late_at_ooo_ms"]["600000"] == 0


def test_lag_is_measured_against_the_running_maximum_not_the_previous_record() -> None:
    # 100, 50, 60: the third record is only 10 behind the PREVIOUS one but 40 behind the maximum.
    out = skew_stats([(100, "A"), (50, "A"), (60, "A")])
    assert out["inversions"] == 2
    assert out["max_lag_ms"] == 50
    assert out["max_backward_step_ms"] == 50  # consecutive: 100 -> 50
    # the 60 record is not a backwards step (+10) but is 40 behind the maximum: it still counts
    assert out["by_pair"]["A_after_A"]["count"] == 2


def test_late_threshold_is_strictly_greater_than_the_bound() -> None:
    # Flink: late when ts <= max - OOO - 1, i.e. when max - ts > OOO.
    out = skew_stats([(2 * MIN, "A"), (0, "A")])
    assert out["late_at_ooo_ms"]["120000"] == 0  # lag == bound is not late
    out = skew_stats([(2 * MIN + 1, "A"), (0, "A")])
    assert out["late_at_ooo_ms"]["120000"] == 1


def test_bank_composition_single_vs_mixed() -> None:
    assert skew_stats([(1, "A"), (2, "A")])["composition"] == "single:A"
    assert skew_stats([(1, "B")])["composition"] == "single:B"
    assert skew_stats([(1, "A"), (2, "B")])["composition"] == "mixed"
    assert skew_stats([])["composition"] == "empty"
    assert skew_stats([(1, "A"), (2, "B")])["by_bank"] == {"A": 1, "B": 1}


def test_inversions_are_split_by_bank_pair() -> None:
    records = [
        (10 * HOUR, "B"),  # B sets the maximum
        (9 * HOUR, "A"),  # A behind B: cross-bank, lag 1 h
        (10 * HOUR + 5, "A"),  # A sets the maximum
        (10 * HOUR, "A"),  # A behind A: within-bank, lag 5 ms
        (10 * HOUR - 10, "B"),  # B behind A: cross-bank, lag 15 ms
        (10 * HOUR + 6, "B"),  # B sets the maximum
        (10 * HOUR + 1, "B"),  # B behind B: within-bank, lag 5 ms
    ]
    out = skew_stats(records)
    pairs = out["by_pair"]
    assert pairs["A_after_B"]["count"] == 1 and pairs["A_after_B"]["max_lag_ms"] == HOUR
    assert pairs["A_after_A"]["count"] == 1 and pairs["A_after_A"]["max_lag_ms"] == 5
    assert pairs["B_after_A"]["count"] == 1 and pairs["B_after_A"]["max_lag_ms"] == 15
    assert pairs["B_after_B"]["count"] == 1 and pairs["B_after_B"]["max_lag_ms"] == 5
    assert out["inversions"] == sum(p["count"] for p in pairs.values())


def test_the_bank_that_set_the_maximum_is_the_first_to_reach_it() -> None:
    # A and B both reach 100; the later record at 100 does not take over the maximum's bank.
    out = skew_stats([(100, "A"), (100, "B"), (90, "B")])
    assert set(out["by_pair"]) == {"B_after_A"}


def test_percentile_nearest_rank() -> None:
    assert percentile_nearest_rank([], 0.99) is None
    assert percentile_nearest_rank([7], 0.99) == 7
    values = list(range(1, 101))
    assert percentile_nearest_rank(values, 0.99) == 99
    assert percentile_nearest_rank(values, 0.5) == 50
    assert percentile_nearest_rank(values, 1.0) == 100


def test_overall_merges_partitions_and_counts_single_bank_partitions() -> None:
    parts = {
        0: [(10, "A"), (5, "A")],  # single:A, one A_after_A inversion, lag 5
        1: [(10, "B"), (7, "B")],  # single:B, one B_after_B inversion, lag 3
        2: [(10, "A"), (8, "B"), (12, "A")],  # mixed, one B_after_A inversion, lag 2
        3: [],  # empty
    }
    out = skew_over_partitions(parts)
    comp = out["composition_counts"]
    assert comp == {"single_bank": 2, "mixed": 1, "empty": 1}
    overall = out["overall"]
    assert overall["messages"] == 7
    assert overall["inversions"] == 3
    assert overall["max_lag_ms"] == 5
    assert overall["by_pair"]["A_after_A"]["count"] == 1
    assert overall["by_pair"]["B_after_B"]["count"] == 1
    assert overall["by_pair"]["B_after_A"]["count"] == 1
    assert out["partitions"]["2"]["composition"] == "mixed"
    # the overall p99 comes from the merged lag values (5, 3, 2), not from the partition p99s
    assert overall["p99_lag_ms"] == 5


def test_lag_by_event_hour_reports_rates_and_connector_lag() -> None:
    # Two banks, one event hour (hour 0 from the epoch): A emitted 3 records over 2 s of wall time
    # and the connector produced them 1 s, 2 s and 3 s after emission.
    h0 = 0
    rows = [
        # (event_ts_ms, bank, replay_emit_ts_ms, connector_ts_ms)
        (h0 + 1, "A", 10_000, 11_000),
        (h0 + 2, "A", 11_000, 13_000),
        (h0 + 3, "A", 12_000, 15_000),
        (HOUR + 1, "B", 20_000, 20_500),
    ]
    out = lag_by_event_hour(rows)
    a0 = out["A"]["0"]
    assert a0["messages"] == 3
    assert a0["connector_lag_ms_max"] == 3000
    assert a0["connector_lag_ms_p50"] == 2000
    assert a0["replay_msgs_per_s"] == 3 / 2  # 3 records over the 2 s between first and last emit
    assert out["B"]["1"]["messages"] == 1
    assert out["B"]["1"]["replay_msgs_per_s"] is None  # one record: no time span, no rate
