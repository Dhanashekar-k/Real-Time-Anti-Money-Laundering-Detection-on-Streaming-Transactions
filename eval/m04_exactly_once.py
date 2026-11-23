"""The exactly-once verdict for a sink: did every input id arrive once, and nothing else?

Used by the EOS probe (eval/m04_eos_probe.py, preflight P1(b)) and, later, by the restart test.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from typing import Any


def exactly_once_report(
    expected: Iterable[int], seen: Iterable[int], max_examples: int = 10
) -> dict[str, Any]:
    """Compare the ids that went in with the ids that came out.

    `duplicates` counts extra copies (an id seen three times is two), `ids_duplicated` counts the
    ids that have extra copies, `unexpected` counts output records whose id was never an input.
    """
    want = Counter(expected)
    got = Counter(seen)
    missing = sorted(i for i in want if got[i] == 0)
    duplicated = sorted(i for i in got if i in want and got[i] > 1)
    unexpected = sorted(i for i in got if i not in want)
    duplicates = sum(got[i] - 1 for i in duplicated)
    return {
        "expected": sum(want.values()),
        "seen": sum(got.values()),
        "distinct_seen": len(got),
        "missing": len(missing),
        "duplicates": duplicates,
        "ids_duplicated": len(duplicated),
        "unexpected": sum(got[i] for i in unexpected),
        "missing_examples": missing[:max_examples],
        "duplicate_examples": duplicated[:max_examples],
        "unexpected_examples": unexpected[:max_examples],
        "exactly_once": not (missing or duplicated or unexpected),
    }
