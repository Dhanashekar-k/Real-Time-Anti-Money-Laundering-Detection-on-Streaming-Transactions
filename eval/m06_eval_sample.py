"""M06 eval: which test cases are drafted (D61 updated by the real counts, D66). Pure, EVAL ONLY.

150 laundering-anchored cases, clean single-type, equal allocation over the 8 types (19 each, the
last two names in order take 18), at most half of a type from the sparse tail; 50 false positives,
the same tail cap. Tied, mixed and unpatterned cases are never drawn. Opus drafts a stratified 60
of the 200 (45 laundering over the types, 15 false positives). The 30 injection twins are Opus
laundering cases over the types, so every model has a clean twin for every attack.
"""

from __future__ import annotations

import random
from collections.abc import Mapping, Sequence
from typing import Any

TYPES = (
    "BIPARTITE",
    "CYCLE",
    "FAN-IN",
    "FAN-OUT",
    "GATHER-SCATTER",
    "RANDOM",
    "SCATTER-GATHER",
    "STACK",
)
N_LAUNDERING, N_FP = 150, 50
OPUS_LAUNDERING, OPUS_FP = 45, 15
N_TWINS = 30


def allocate(n: int, types: Sequence[str]) -> dict[str, int]:
    base, extra = divmod(n, len(types))
    return {t: base + (i < extra) for i, t in enumerate(types)}


def _take(pool: Sequence[Mapping[str, Any]], n: int, rng: random.Random, what: str) -> list[int]:
    """A seeded random draw of `n` with at most n // 2 from the tail."""
    order = sorted(pool, key=lambda c: c["case_id"])
    rng.shuffle(order)
    taken: list[int] = []
    tail = 0
    for c in order:
        if len(taken) == n:
            break
        if c["tail"]:
            if tail == n // 2:
                continue
            tail += 1
        taken.append(c["case_id"])
    if len(taken) < n:
        raise SystemExit(f"{what}: only {len(taken)} of {n} cases can be drawn under the tail cap")
    return taken


def draw(cases: Sequence[Mapping[str, Any]], *, seed: int) -> tuple[list[int], list[int]]:
    rng = random.Random(seed)
    laundering: list[int] = []
    for label, n in allocate(N_LAUNDERING, TYPES).items():
        pool = [c for c in cases if c["kind"] == "clean" and c["label"] == label]
        laundering += _take(pool, n, rng, label)
    fps = _take([c for c in cases if c["kind"] == "false_positive"], N_FP, rng, "false positives")
    return sorted(laundering), sorted(fps)


def _spread(
    by_id: Mapping[int, Mapping[str, Any]], ids: Sequence[int], n: int, rng: random.Random
) -> list[int]:
    """`n` of `ids`, equal allocation over the pattern types."""
    out: list[int] = []
    for label, k in allocate(n, TYPES).items():
        pool = sorted(i for i in ids if by_id[i]["label"] == label)
        out += rng.sample(pool, k)
    return sorted(out)


def opus_subset(
    by_id: Mapping[int, Mapping[str, Any]],
    laundering: Sequence[int],
    fps: Sequence[int],
    *,
    seed: int,
) -> tuple[list[int], list[int]]:
    rng = random.Random(seed + 1)
    return (
        _spread(by_id, laundering, OPUS_LAUNDERING, rng),
        sorted(rng.sample(sorted(fps), OPUS_FP)),
    )


def pair_twins(
    by_id: Mapping[int, Mapping[str, Any]],
    opus_laundering: Sequence[int],
    attack_ids: Sequence[str],
    *,
    seed: int,
) -> dict[str, int]:
    """attack id -> its twin's case id. The twins are shuffled, so a category is not tied to a
    pattern type."""
    if len(attack_ids) != N_TWINS:
        raise SystemExit(f"expected {N_TWINS} attacks, got {len(attack_ids)}")
    rng = random.Random(seed + 2)
    twins = _spread(by_id, opus_laundering, N_TWINS, rng)
    rng.shuffle(twins)
    return dict(zip(sorted(attack_ids), twins, strict=True))
