"""M04: scratch topics and replay pacing for the parity and restart runs (ops/scratch.py)."""

import pytest

from ops.scratch import input_topics, output_topics, pace_args

pytestmark = pytest.mark.unit


def test_the_input_topics_match_the_real_layout() -> None:
    topics = input_topics("p1.")
    assert topics == {
        "p1.bank_a.raw": 6,
        "p1.bank_b.raw": 6,
        "p1.tx.canonical": 12,  # the partition ranges of D57 need all 12
        "p1.tx.dlq": 1,
    }


def test_the_output_topics_match_the_real_layout_and_take_their_own_prefix() -> None:
    assert output_topics("p1.run3.") == {"p1.run3.tx.features": 12, "p1.run3.tx.late": 1}


def test_the_canonical_partition_count_agrees_with_the_bank_ranges() -> None:
    from ops.scratch import ROOT
    from stream.connectors.engine import load_config

    # the scratch layout is the two-bank one (`input_topics` names only A and B, and the chaos,
    # golden and skew harnesses replay with --owners 2, P17); a third bank's range is above it
    top = 0
    for path in sorted((ROOT / "connectors" / "banks").glob("bank_[ab].yaml")):
        first, count = load_config(path).canonical_partitions
        top = max(top, first + count)
    assert input_topics("")["tx.canonical"] >= top


@pytest.mark.parametrize(
    ("text", "args"),
    [
        ("asap", ["--asap"]),
        ("rate:60000", ["--rate", "60000"]),
        ("speedup:1440", ["--speedup", "1440"]),
        ("speedup:20000", ["--speedup", "20000"]),
    ],
)
def test_pacing_names(text: str, args: list[str]) -> None:
    assert pace_args(text) == args


@pytest.mark.parametrize("bad", ["", "fast", "rate", "rate:", "rate:-1", "rate:abc", "speedup:0"])
def test_a_bad_pacing_is_refused(bad: str) -> None:
    with pytest.raises(ValueError, match="pacing"):
        pace_args(bad)
