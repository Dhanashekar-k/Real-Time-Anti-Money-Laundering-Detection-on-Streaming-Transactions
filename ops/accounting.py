"""Per-partition record accounting of P2-B01 (experiment P2-E-B3): every record in is out somewhere.

OWNER: human. The body of `conservation` is the owner's (CLAUDE.md rule 4, the same rule as
`ops/reconcile.py:compare`): it fixes what V1-13 left open, which is that a record can vanish at a
partition boundary without any counter noticing. This file holds the signature, the dataclass and
the contract only. Cases live in `planning/v2/b01_cases.md`; `tests/unit/test_b01_owner_stubs.py`
reads them and turns green when the body is implemented.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

# The keys of `PartitionAccount.out`. A boundary uses `canonical` (raw -> tx.canonical, the
# connectors) or `scored` (tx.features -> tx.scores, the scorer), not both.
OUT_KEYS = (
    "canonical",
    "scored",
    "dlq",
    "late",
    "dedup_dropped",
    "held_at_end",
    "in_flight_at_stop",
    "retry_pending",
)

# One (boundary, partition) pair, e.g. ("tx.canonical->tx.features", 7).
Key = tuple[str, int]


@dataclass(frozen=True)
class PartitionAccount:
    """What entered one partition of one boundary and where each record ended up.

    `in_` is the JSON key `in` (a Python keyword). `out` has only keys of `OUT_KEYS`; a category
    that does not apply is absent or 0. `residual` is what the owner's `conservation` computed:
    0 means every record is accounted for, anything else is a finding to locate, never to hide.
    """

    boundary: str
    partition: int
    in_: int
    out: dict[str, int] = field(default_factory=dict)
    residual: int = 0

    def __post_init__(self) -> None:
        unknown = set(self.out) - set(OUT_KEYS)
        if unknown:
            raise ValueError(f"unknown out categories {sorted(unknown)}; allowed: {OUT_KEYS}")

    def to_dict(self) -> dict[str, Any]:
        """The `accounting.json` shape: `{boundary, partition, in, out, residual}`."""
        return {
            "boundary": self.boundary,
            "partition": self.partition,
            "in": self.in_,
            "out": dict(self.out),
            "residual": self.residual,
        }


def conservation(  # OWNER: human
    offsets: Mapping[Key, tuple[int, int]],
    consumed: Mapping[Key, int],
    categories: Mapping[Key, Mapping[str, int]],
) -> list[PartitionAccount]:
    """One `PartitionAccount` per (boundary, partition) of `offsets`, sorted by that pair.

    Contract (the shape; the law is the owner's):
      - `offsets`: `(boundary, partition) -> (low, high)`, the log-start and log-end offsets of the
        input partition when the run stopped, `read_committed`. `high - low` records entered.
      - `consumed`: `(boundary, partition) -> next offset the downstream consumer group would
        read` (its committed position). What lies between it and `high` was in flight at stop.
      - `categories`: `(boundary, partition) -> {out category: count}` for the categories of
        `OUT_KEYS` the run measured (output topic counts, DLQ, `tx.late`, dedup drops, state still
        held by the job, retries pending).
    Returns the accounts with `in_ = high - low`, the `out` counts, and `residual` = what the
    categories do not explain. A (boundary, partition) present in `categories` or `consumed` but
    absent from `offsets` is the owner's decision (a missing partition must be DETECTED, P2-E-B3).
    Pure: no I/O. `residual == 0` for every account is the pass condition of a run.
    """
    raise NotImplementedError("owner")
