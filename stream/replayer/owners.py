"""Which bank owns a row at replay time (D87 b).

The lake's `owner_bank_id` is `batch/spark/common.owner_bank_id`: the last hex digit of
`md5(sender_bank)` modulo 2 (A or B). M10 needs a third bank, so `--owners 3` takes the same digit
modulo 3 (0 is A, 1 is B, 2 is C). It is computed here, at replay time, from `sender_bank` only:
the lake, Iceberg and `features_tx` are not rewritten, and nothing under `features/ batch/ ml/`
changes (D68). For `n = 2` the function agrees with the lake's rule
(`tests/unit/test_owners.py` checks it on thousands of bank codes), so `--owners 2` could be
computed here too; the replayer keeps reading the lake's column for it, so its output stays
exactly what it was.
"""

import hashlib
from functools import lru_cache

NAMES = "ABC"
SUPPORTED = (2, 3)


@lru_cache(maxsize=65_536)
def owner_bank_id(sender_bank: str, n: int) -> str:
    """'A', 'B' (and 'C' for n = 3) from the last hex digit of md5(sender_bank) modulo n."""
    if n not in SUPPORTED:
        raise ValueError(f"owners must be one of {SUPPORTED}, got {n}")
    digit = int(hashlib.md5(sender_bank.encode()).hexdigest()[-1], 16)  # noqa: S324 - not security
    return NAMES[digit % n]


def bank_names(n: int) -> tuple[str, ...]:
    if n not in SUPPORTED:
        raise ValueError(f"owners must be one of {SUPPORTED}, got {n}")
    return tuple(NAMES[:n])
