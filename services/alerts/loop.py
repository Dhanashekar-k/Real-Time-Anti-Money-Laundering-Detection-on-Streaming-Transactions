"""The alert service's consume loop: one DB transaction per Kafka batch, then the offsets.

`run_once` is the whole at-least-once-plus-idempotency argument in a few lines: poll, decode, one
transaction (`core.process_batch`), COMMIT, and only then commit the offsets. `after_db_commit` is a
hook for the crash test (an exception there models a process killed between the two commits).
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from services.alerts import core

BATCH = 500
POLL_S = 0.05
PARTITION_EOF = -191  # confluent_kafka.KafkaError._PARTITION_EOF


@dataclass
class ServiceState:
    thresholds: Mapping[str, core.Threshold]
    names_by_spec: Mapping[int, Sequence[str]]
    allow_model_mismatch: bool = False


def run_once(
    consumer: Any,
    pool: Any,
    state: ServiceState,
    *,
    decode: Callable[[Any], dict[str, Any]],
    after_db_commit: Callable[[], None] | None = None,
    now_ms: Callable[[], int] = lambda: int(time.time() * 1000),
) -> core.BatchResult | None:
    """Process one polled batch. Returns None if nothing was polled (and commits nothing)."""
    msgs = []
    for m in consumer.consume(BATCH, POLL_S):
        err = m.error()
        if err is None:
            msgs.append(m)
        elif err.code() != PARTITION_EOF:
            raise RuntimeError(f"consumer error: {err}")  # as the scorer does: never skip silently
    if not msgs:
        return None
    scores = [decode(m.value()) for m in msgs]
    started = time.perf_counter()
    with pool.connection() as conn, conn.transaction():
        result = core.process_batch(
            conn, scores, state.thresholds, state.names_by_spec, now_ms(),
            allow_model_mismatch=state.allow_model_mismatch,
        )  # fmt: skip
    result.db_seconds = time.perf_counter() - started  # includes the COMMIT
    result.records_in = len(scores)
    # the transaction has committed here. A crash from now until the offsets are committed replays
    # the batch, and the unique key on alerts.tx_id turns the replay into duplicates_suppressed.
    if after_db_commit is not None:
        after_db_commit()
    consumer.commit(asynchronous=False)
    return result
