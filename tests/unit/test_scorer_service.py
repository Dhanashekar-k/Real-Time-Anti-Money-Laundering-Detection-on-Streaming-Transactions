"""The scorer's batch loop and model watcher (M05 step 1), with a fake consumer and producer.

The loop's contract: one model per batch, spec mismatches go to the DLQ and are never scored, and
the offsets are committed only after every output record was delivered (at-least-once).
"""

import numpy as np
import pytest
import xgboost as xgb

from services.common.thresholds import Threshold
from services.scorer import core, service

pytestmark = pytest.mark.unit

NAMES = [f"f{i}" for i in range(4)]
THR = {"A": Threshold(0.5, "v1", "1"), "B": Threshold(0.5, "v1", "1")}


def make_bundle(version: str, spec: int = 1, seed: int = 0) -> core.ModelBundle:
    rng = np.random.default_rng(seed)
    x = rng.normal(size=(300, len(NAMES))).astype(np.float32)
    y = (x[:, 0] + x[:, 1] > 0.5).astype(int)
    d = xgb.DMatrix(x, label=y, feature_names=NAMES)
    b = xgb.train({"objective": "binary:logistic", "max_depth": 2, "seed": seed}, d, 5)
    return core.ModelBundle(b, "aml-xgb", version, spec, NAMES, best_iteration=4)


def row(i: int, spec: int = 1) -> dict:
    return {
        "tx_id": i, "bank_id": "A" if i % 2 else "B", "event_ts_ms": 1_661_990_400_000 + i,
        "sender_key": f"A:S{i}", "receiver_key": f"A:R{i}", "amount_paid_usd_cents": 100 + i,
        "spec_version": spec, "values": [float(i % 5), 1.0, None, 0.5],
        "replay_emit_ts_ms": 1, "connector_ts_ms": 2, "features_ts_ms": 3,
    }  # fmt: skip


class Msg:
    def __init__(self, o, v):
        self._o, self._v = o, v

    def value(self):
        return self._v

    def error(self):
        return None

    def partition(self):
        return 3

    def offset(self):
        return self._o

    def topic(self):
        return "tx.features"


class FakeConsumer:
    def __init__(self, batches):
        self.batches = list(batches)
        self.commits = 0

    def consume(self, n, timeout):
        return self.batches.pop(0) if self.batches else []

    def commit(self, asynchronous=False):
        self.commits += 1


class FakeProducer:
    def __init__(self, fail=0):
        self.scores, self.dlq, self.fail, self.order = [], [], fail, []

    def produce_score(self, s):
        self.scores.append(s)

    def produce_dlq(self, rec):
        self.dlq.append(rec)

    def flush(self):
        self.order.append("flush")
        return self.fail  # number of deliveries that failed


class FakeRegistry:
    def __init__(self, version="3"):
        self.version = version
        self.loads = []
        self.bundles = {"3": make_bundle("3", seed=0), "6": make_bundle("6", seed=1)}

    def resolve(self):
        return self.version

    def load(self, version):
        self.loads.append(version)
        return self.bundles[version]


class Clock:
    t = 0.0

    def __call__(self):
        return self.t


def watcher(reg, clock, allowed=None):
    return service.ModelWatcher(reg.resolve, reg.load, allowed or (lambda: {"3", "6"}), 60, clock)


def go(consumer, producer, w):
    return service.run_once(
        consumer, producer, w, lambda: THR, decode=lambda m: m.value(), now_ms=lambda: 9
    )


def test_the_model_is_loaded_once_and_the_alias_is_not_asked_again_before_the_interval():
    reg, clock = FakeRegistry(), Clock()
    w = watcher(reg, clock)
    assert w.for_next_batch().version == "3"
    reg.version = "6"
    clock.t = 59
    assert w.for_next_batch().version == "3" and reg.loads == ["3"]


def test_scorer_hot_swap():
    """The alias changes between batches: later scores carry the new version; no batch mixes."""
    reg, clock = FakeRegistry(), Clock()
    w, prod = watcher(reg, clock), FakeProducer()
    cons = FakeConsumer(
        [[Msg(i, row(i)) for i in range(5)], [Msg(i, row(i)) for i in range(5, 10)]]
    )
    go(cons, prod, w)
    reg.version, clock.t = "6", 61
    go(cons, prod, w)
    versions = [s["model_version"] for s in prod.scores]
    assert versions[:5] == ["3"] * 5 and versions[5:] == ["6"] * 5
    assert w.swaps == 1


def test_a_flip_during_a_batch_does_not_change_that_batch():
    reg, clock = FakeRegistry(), Clock()
    w = watcher(reg, clock)

    class FlipOnProduce(FakeProducer):
        def produce_score(self, s):
            reg.version, clock.t = "6", 1000  # the alias moves while the batch is being written
            super().produce_score(s)

    prod = FlipOnProduce()
    go(FakeConsumer([[Msg(i, row(i)) for i in range(8)]]), prod, w)
    assert {s["model_version"] for s in prod.scores} == {"3"}
    assert reg.loads == ["3"]  # nothing was loaded mid-batch either


def test_a_version_the_attestation_does_not_name_is_never_loaded():
    reg, clock = FakeRegistry(), Clock()
    w = watcher(reg, clock, allowed=lambda: {"3"})
    w.for_next_batch()
    reg.version, clock.t = "6", 61
    assert w.for_next_batch().version == "3"
    assert w.swaps_refused == 1 and reg.loads == ["3"]  # "6" was not even loaded


def test_a_failed_swap_keeps_the_current_model():
    reg, clock = FakeRegistry(), Clock()
    w = watcher(reg, clock, allowed=lambda: {"3", "6", "9"})
    w.for_next_batch()
    reg.version, clock.t = "9", 61  # no such version: load raises
    assert w.for_next_batch().version == "3" and w.swap_errors == 1


def test_the_first_load_failing_is_an_error():
    reg = FakeRegistry(version="9")
    with pytest.raises(KeyError):
        watcher(reg, Clock(), allowed=lambda: {"9"}).for_next_batch()


def test_the_first_load_of_an_unattested_version_is_an_error():
    with pytest.raises(RuntimeError, match="attested"):
        watcher(FakeRegistry(version="6"), Clock(), allowed=lambda: {"3"}).for_next_batch()


def test_scorer_spec_mismatch():
    reg, clock = FakeRegistry(), Clock()
    prod = FakeProducer()
    cons = FakeConsumer([[Msg(0, row(1)), Msg(1, row(2, spec=2)), Msg(2, row(3))]])
    stats = go(cons, prod, watcher(reg, clock))
    assert [s["tx_id"] for s in prod.scores] == [1, 3]  # tx 2 is never scored
    assert len(prod.dlq) == 1 and prod.dlq[0]["error_code"] == "SPEC_MISMATCH"
    assert (prod.dlq[0]["partition"], prod.dlq[0]["offset"]) == (3, 1)
    assert stats.spec_mismatch == 1 and stats.scored == 2


def test_offsets_are_committed_only_after_every_delivery_succeeded():
    reg, clock = FakeRegistry(), Clock()
    events = []
    cons, prod = FakeConsumer([[Msg(i, row(i)) for i in range(5)]]), FakeProducer()
    orig_flush, orig_commit = prod.flush, cons.commit
    prod.flush = lambda: (events.append("flush"), orig_flush())[1]
    cons.commit = lambda asynchronous=False: (events.append("commit"), orig_commit())[1]
    go(cons, prod, watcher(reg, clock))
    assert events == ["flush", "commit"] and cons.commits == 1  # the ORDER, not only the counts


def test_a_failed_delivery_commits_nothing_and_raises():
    reg, clock = FakeRegistry(), Clock()
    cons, prod = FakeConsumer([[Msg(i, row(i)) for i in range(5)]]), FakeProducer(fail=1)
    with pytest.raises(service.DeliveryFailed):
        go(cons, prod, watcher(reg, clock))
    assert cons.commits == 0


def test_an_empty_poll_scores_nothing_and_commits_nothing():
    cons, prod = FakeConsumer([]), FakeProducer()
    assert go(cons, prod, watcher(FakeRegistry(), Clock())) is None
    assert cons.commits == 0 and prod.scores == []


def test_candidate_counts_are_reported():
    reg, clock = FakeRegistry(), Clock()
    prod = FakeProducer()
    stats = go(FakeConsumer([[Msg(i, row(i)) for i in range(40)]]), prod, watcher(reg, clock))
    assert stats.candidates == sum(s["is_candidate"] for s in prod.scores)
    assert stats.model_version == "3" and stats.scored == 40


@pytest.mark.skip(
    reason="M07 TODO(human): the scorer refuses a swap until bank_thresholds names it"
)
def test_the_scorer_refuses_a_swap_until_bank_thresholds_names_the_new_model():
    """M07 (D60). The alert service now stops on a score whose model its threshold was not tuned
    for, so a swap whose threshold row is still waiting for maker-checker approval would halt
    alerting. Expected: `ModelWatcher` keeps the loaded model (counting `swaps_refused`) while no
    current `bank_thresholds` row has `model_version` equal to the new version, and swaps at the
    first poll after one does. Needs the `thresholds` argument of `ModelWatcher` (not written)."""
    raise AssertionError("write the body with the implementation, M07")


def test_every_score_carries_the_time_the_batch_was_received_not_after_scored_ts_ms():
    """P2-B01.2: `scorer_recv_ts_ms` is taken when `consume()` returns, before scoring."""
    ticks = iter(range(1000, 1100))
    w = watcher(FakeRegistry(), Clock())
    consumer = FakeConsumer([[Msg(i, row(i)) for i in range(5)]])
    producer = FakeProducer()
    service.run_once(
        consumer, producer, w, lambda: THR, decode=lambda m: m.value(), now_ms=lambda: next(ticks)
    )
    assert len(producer.scores) == 5
    recv = {s["scorer_recv_ts_ms"] for s in producer.scores}
    assert recv == {1000}  # one value per polled batch, the first clock read after the poll
    for s in producer.scores:
        assert s["scorer_recv_ts_ms"] <= s["scored_ts_ms"]
    assert {s["scored_ts_ms"] for s in producer.scores} == {1001}
