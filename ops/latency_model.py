"""The per-record watermark-wait model of P2-B01 (experiment P2-E-B1).

OWNER: human. The body of `predict_watermark_wait_ms` is the owner's (CLAUDE.md rule 4): it is the
model whose prediction is written and hashed BEFORE each run and then compared with the measured
gap `features_ts_ms - connector_ts_ms` by `ops/latency_fit.py`. This file holds the signature and
the contract only. Cases live in `planning/v2/b01_cases.md`; `tests/unit/test_b01_owner_stubs.py`
reads them and turns green when the body is implemented.
"""

from __future__ import annotations

from collections.abc import Sequence


def predict_watermark_wait_ms(  # OWNER: human
    event_ts_ms: int,
    partition_progress: Sequence[tuple[int, int]],
    B_ms: int,  # noqa: N803 - the name of the bound in the experiment text
    g_ms: float,
    v: float,
) -> float:
    """Predicted time, in milliseconds, one record waits for the event-time watermark.

    The wait is the gap `features_ts_ms - connector_ts_ms` of `contracts/timestamps.md`: from the
    moment the record is in `tx.canonical` to the moment the Flink job releases it, which happens
    when the watermark of its partition passes `event_ts_ms`.

    Contract (the shape; the model itself is the owner's):
      - `event_ts_ms`: the record's event time, epoch milliseconds, UTC.
      - `partition_progress`: how event time advanced in the record's `tx.canonical` partition, as
        `(wall_clock_ms, max_event_ts_ms_seen_so_far)` points in wall-clock order (the order the
        job read them), for that partition only.
      - `B_ms`: the out-of-orderness bound of the run (`--ooo-ms`), 0, 60_000 or 120_000.
      - `g_ms`: the model's additive term in milliseconds (the owner defines it: the skew term of
        P2-E-B1).
      - `v`: the model's rate parameter (the owner defines it).
    Returns the predicted wait, milliseconds, a float >= 0. Pure and deterministic: the same
    arguments give the same value, no clock, no randomness, no I/O. A record the watermark never
    reaches within `partition_progress` is the owner's decision (return `math.inf` or raise
    `ValueError`), recorded in `planning/v2/b01_cases.md`.
    """
    raise NotImplementedError("owner")
