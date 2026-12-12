"""Per-partition record accounting of P2-B01 (experiment P2-E-B3): every record in is out somewhere.

OWNER: human. The body of `conservation` is the owner's (CLAUDE.md rule 4, the same rule as
`ops/reconcile.py:compare`): it fixes what V1-13 left open, which is that a record can vanish at a
partition boundary without any counter noticing. This file holds the signature, the dataclass and
the contract only. Cases live in `planning/v2/b01_cases.md`; `tests/unit/test_b01_owner_stubs.py`
reads them and turns green when the body is implemented.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "V2" / "b01"
INPUTS = "accounting_inputs.json"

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


# --- the plumbing around the owner's body (not owner code) --------------------------------------


def load_inputs(
    path: Path,
) -> tuple[dict[Key, tuple[int, int]], dict[Key, int], dict[Key, dict[str, int]]]:
    """`accounting_inputs.json` -> the three mappings `conservation` takes.

    The file is `{"offsets": [[boundary, partition, low, high], ...], "consumed": [[boundary,
    partition, next_offset], ...], "categories": [[boundary, partition, {category: n}], ...]}`,
    the same lists `planning/v2/b01_cases.md` uses. Who writes it for a live run (the collector of
    end-of-run offsets and counters) is not decided yet, see planning/v2/reports/P2-B01.md."""
    doc = json.loads(path.read_text())
    return (
        {(b, int(p)): (int(lo), int(hi)) for b, p, lo, hi in doc["offsets"]},
        {(b, int(p)): int(n) for b, p, n in doc["consumed"]},
        {(b, int(p)): {k: int(v) for k, v in c.items()} for b, p, c in doc["categories"]},
    )


def run_accounting(
    run: str,
    results_dir: Path = RESULTS,
    conservation: Callable[..., list[PartitionAccount]] = conservation,
) -> dict[str, Any]:
    """Read the run's inputs, call `conservation`, write `accounting.json` next to them."""
    directory = results_dir / run
    offsets, consumed, categories = load_inputs(directory / INPUTS)
    accounts = conservation(offsets, consumed, categories)
    if not accounts:
        raise ValueError(f"{run}: conservation returned no partition account; that is not a pass")
    nonzero = [
        {"boundary": a.boundary, "partition": a.partition, "residual": a.residual}
        for a in accounts
        if a.residual != 0
    ]
    doc = {
        "run": run,
        "accounts": [a.to_dict() for a in accounts],
        "all_residual_zero": not nonzero,
        "nonzero_residual": nonzero,
    }
    (directory / "accounting.json").write_text(json.dumps(doc, indent=1) + "\n")
    return doc


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="per-partition record accounting of one run")
    p.add_argument("--run", required=True)
    p.add_argument("--results-dir", type=Path, default=RESULTS)
    args = p.parse_args(argv)
    if not (args.results_dir / args.run / INPUTS).is_file():
        print(f"{args.results_dir / args.run / INPUTS} does not exist", file=sys.stderr)
        return 2
    try:
        doc = run_accounting(args.run, args.results_dir)
    except NotImplementedError as exc:
        print(f"conservation is not implemented yet: {exc} (OWNER: human)", file=sys.stderr)
        return 3
    from batch.spark import common

    path = args.results_dir / args.run / "accounting.json"
    path.write_text(json.dumps({**doc, **common.provenance()}, indent=1) + "\n")
    print(
        f"{len(doc['accounts'])} partition accounts, all residual zero: {doc['all_residual_zero']}"
    )
    for row in doc["nonzero_residual"]:
        print(f"  RESIDUAL {row['residual']} at {row['boundary']}[{row['partition']}]")
    print(f"-> {path}")
    return 0 if doc["all_residual_zero"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
