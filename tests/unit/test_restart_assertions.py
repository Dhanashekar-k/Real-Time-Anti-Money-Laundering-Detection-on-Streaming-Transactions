"""M04: the exactly-once verdict used by the EOS probe (P1(b)) and the restart test (step 9).

The verdict decides whether a Kafka sink delivered each input exactly once, so it is tested on
hand-made id lists before it is trusted with a real run (a checker that cannot see a duplicate
would print "exactly once" for any run).
"""

from eval.m04_exactly_once import exactly_once_report


def test_exact_delivery_is_exactly_once() -> None:
    report = exactly_once_report(range(5), [3, 1, 0, 4, 2])
    assert report["exactly_once"] is True
    assert report["missing"] == 0 and report["duplicates"] == 0 and report["unexpected"] == 0
    assert report["expected"] == 5 and report["seen"] == 5 and report["distinct_seen"] == 5


def test_a_missing_id_is_reported_with_examples() -> None:
    report = exactly_once_report(range(5), [0, 1, 3, 4])
    assert report["exactly_once"] is False
    assert report["missing"] == 1
    assert report["missing_examples"] == [2]


def test_a_duplicate_is_counted_per_extra_copy() -> None:
    report = exactly_once_report(range(3), [0, 1, 1, 1, 2])
    assert report["exactly_once"] is False
    assert report["duplicates"] == 2  # id 1 delivered three times = two extra copies
    assert report["ids_duplicated"] == 1
    assert report["duplicate_examples"] == [1]
    assert report["missing"] == 0


def test_an_id_that_was_never_an_input_is_unexpected() -> None:
    report = exactly_once_report(range(3), [0, 1, 2, 99])
    assert report["exactly_once"] is False
    assert report["unexpected"] == 1
    assert report["unexpected_examples"] == [99]


def test_missing_and_duplicate_together() -> None:
    report = exactly_once_report([1, 2, 3], [1, 1, 3])
    assert (report["missing"], report["duplicates"]) == (1, 1)
    assert report["exactly_once"] is False


def test_empty_output_misses_everything() -> None:
    report = exactly_once_report(range(4), [])
    assert report["missing"] == 4 and report["exactly_once"] is False


def test_examples_are_capped() -> None:
    report = exactly_once_report(range(1000), [], max_examples=5)
    assert report["missing"] == 1000
    assert report["missing_examples"] == [0, 1, 2, 3, 4]
