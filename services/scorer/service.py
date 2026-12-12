"""The scorer's batch loop and model watcher (M05).

One batch uses ONE model: the watcher decides about a swap before the batch is polled, never
during it, so no batch mixes versions. A version is loaded only if the host-side provenance gate
attested it (`services/common/provenance.py`); anything else stays unloaded and is counted. Rows
built under a different feature spec go to `tx.dlq` as SPEC_MISMATCH and are never scored.
Offsets are committed only after every output record was delivered: at-least-once, with the alert
service absorbing a duplicate (the unique key on `alerts.tx_id`).
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from services.common.thresholds import Threshold
from services.scorer import core

BATCH = 500
POLL_S = 0.05
PARTITION_EOF = -191  # confluent_kafka.KafkaError._PARTITION_EOF


class DeliveryFailed(RuntimeError):
    """An output record was not delivered: no offsets are committed and the batch is re-read."""


@dataclass
class BatchStats:
    model_version: str
    scored: int
    candidates: int
    spec_mismatch: int
    records_in: int = 0  # feature rows consumed (scored + sent to the DLQ)
    latencies_ms: list[int] = field(default_factory=list)  # replay emit -> scored, per score


class ModelWatcher:
    def __init__(
        self,
        resolve: Callable[[], str],
        load: Callable[[str], core.ModelBundle],
        allowed: Callable[[], set[str]],
        poll_s: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._resolve, self._load, self._allowed = resolve, load, allowed
        self.poll_s, self._clock = poll_s, clock
        self._current: core.ModelBundle | None = None
        self._checked_at = float("-inf")
        self.swaps = 0
        self.swaps_refused = 0
        self.swap_errors = 0

    def for_next_batch(self) -> core.ModelBundle:
        now = self._clock()
        if self._current is None:
            version = self._resolve()
            if version not in self._allowed():
                raise RuntimeError(f"model v{version} is not attested by the provenance gate")
            self._current = self._load(version)  # a failure here is an error, not a fallback
            self._checked_at = now
        elif now - self._checked_at >= self.poll_s:
            self._checked_at = now
            try:
                version = self._resolve()
                if version != self._current.version:
                    # TODO(human) [M07, D60]: refuse the swap (count `swaps_refused`) until a
                    # current
                    # `bank_thresholds` row has `model_version == version`. Without it a promotion
                    # whose threshold row still waits for maker-checker approval makes the alert
                    # service stop on the first score of the new model. Test (skipped until then):
                    # tests/unit/test_scorer_service.py::
                    # test_the_scorer_refuses_a_swap_until_bank_thresholds_names_the_new_model
                    if version not in self._allowed():
                        self.swaps_refused += 1
                    else:
                        self._current = self._load(version)
                        self.swaps += 1
            except Exception:  # noqa: BLE001 - keep serving the current model, count it
                self.swap_errors += 1
        return self._current


def run_once(
    consumer: Any,
    producer: Any,
    watcher: ModelWatcher,
    thresholds: Callable[[], Mapping[str, Threshold]],
    *,
    decode: Callable[[Any], dict[str, Any]],
    now_ms: Callable[[], int] = lambda: int(time.time() * 1000),
) -> BatchStats | None:
    """Score one polled batch and commit its offsets once everything was delivered."""
    bundle = watcher.for_next_batch()  # the only place the model can change: before the poll
    msgs = []
    for m in consumer.consume(BATCH, POLL_S):
        err = m.error()
        if err is None:
            msgs.append(m)
        elif err.code() != PARTITION_EOF:
            raise RuntimeError(f"consumer error: {err}")
    if not msgs:
        return None
    recv_ms = now_ms()  # P2-B01: when consume() returned this batch, before decode and scoring
    to_score: list[dict[str, Any]] = []
    mismatched: list[tuple[Any, dict[str, Any]]] = []
    for m in msgs:
        row = decode(m)
        if row["spec_version"] != bundle.spec_version:
            mismatched.append((m, row))
        else:
            to_score.append(row)
    scores = core.score_batch(
        bundle, to_score, {bank: t.value for bank, t in thresholds().items()}, now_ms(),
        recv_ms=recv_ms,
    )  # fmt: skip
    # the DLQ records are produced only after scoring succeeded: a scoring crash must not leave
    # duplicates in the DLQ when the batch is read again
    for m, row in mismatched:
        producer.produce_dlq(
            core.dlq_for_mismatch(row, bundle, m.topic(), m.partition(), m.offset())
        )
    mismatches = len(mismatched)
    for s in scores:
        producer.produce_score(s)
    failed = producer.flush()
    if failed:
        raise DeliveryFailed(f"{failed} output record(s) were not delivered")
    consumer.commit(asynchronous=False)
    return BatchStats(
        bundle.version, len(scores), sum(s["is_candidate"] for s in scores), mismatches,
        records_in=len(msgs),
        latencies_ms=[
            s["scored_ts_ms"] - s["replay_emit_ts_ms"]
            for s in scores
            if s.get("replay_emit_ts_ms") is not None
        ],
    )  # fmt: skip
