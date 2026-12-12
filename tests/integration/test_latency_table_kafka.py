"""ops/latency_table.py against a real broker, on a scratch topic with known contents (B01.5).

Every record comes back exactly once with the partition and offset it was written at, including
an empty partition and records produced transactionally (their control records take offsets, so
a record's offset is not its position in a list). Needs `make up`. The topic is deleted afterwards.
"""

import json
import uuid
from collections.abc import Iterator

import pytest
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from ops import latency_table as lt
from stream.settings import CLIENT_CONFIG

pytestmark = pytest.mark.integration

BROKERS = "localhost:19092"
PARTITIONS = 4


@pytest.fixture
def topic() -> Iterator[str]:
    name = f"b01test.{uuid.uuid4().hex[:8]}.tx.scores"
    admin = AdminClient({"bootstrap.servers": BROKERS, **CLIENT_CONFIG})
    for f in admin.create_topics([NewTopic(name, PARTITIONS, 1)]).values():
        f.result(30)
    try:
        yield name
    finally:
        for f in admin.delete_topics([name]).values():
            try:
                f.result(30)
            except Exception:  # noqa: BLE001 - best effort clean-up
                pass


def record(tx_id: int) -> dict[str, int]:
    return {
        "tx_id": tx_id, "event_ts_ms": 1_000 * tx_id, "replay_emit_ts_ms": 1, "connector_ts_ms": 2,
        "features_ts_ms": 3, "scorer_recv_ts_ms": 4, "scored_ts_ms": 5,
    }  # fmt: skip


def test_every_record_is_returned_once_with_its_partition_and_offset(topic: str) -> None:
    layout = {0: [1, 2, 3, 4, 5], 1: [6, 7], 3: list(range(100, 160))}  # partition 2 stays empty
    producer = Producer({"bootstrap.servers": BROKERS, **CLIENT_CONFIG})
    written: dict[tuple[int, int], int] = {}
    for part, ids in layout.items():
        for i, tx_id in enumerate(ids):
            producer.produce(topic, json.dumps(record(tx_id)).encode(), partition=part)
            written[(part, i)] = tx_id
    assert producer.flush(30) == 0

    consumer = lt.make_consumer(BROKERS)
    try:
        rows, account = lt.read_scores(consumer, topic, json.loads, timeout_s=60)
    finally:
        consumer.close()

    got = {(r["src_partition"], r["src_offset"]): r["tx_id"] for r in rows}
    assert len(rows) == len(got) == sum(map(len, layout.values()))  # once each
    assert got == written
    assert [(a.partition, a.records) for a in account] == [(0, 5), (1, 2), (2, 0), (3, 60)]
    assert all(a.gap == 0 and a.eof for a in account)
    assert (account[0].low, account[0].high) == (0, 5)


def test_a_transactional_producer_leaves_markers_and_the_offsets_stay_true(topic: str) -> None:
    producer = Producer(
        {"bootstrap.servers": BROKERS, **CLIENT_CONFIG,
         "transactional.id": f"b01-{uuid.uuid4().hex[:6]}"}
    )  # fmt: skip
    producer.init_transactions(30)
    for batch in range(3):
        producer.begin_transaction()
        for j in range(4):
            tx_id = batch * 10 + j
            producer.produce(topic, json.dumps(record(tx_id)).encode(), partition=0)
        producer.commit_transaction(30)
    consumer = lt.make_consumer(BROKERS)
    try:
        rows, account = lt.read_scores(consumer, topic, json.loads, timeout_s=60)
    finally:
        consumer.close()
    assert len(rows) == 12
    offsets = sorted(r["src_offset"] for r in rows)
    assert len(set(offsets)) == 12
    assert offsets != list(range(12))  # control records took offsets between the batches
    by_offset = {r["src_offset"]: r["tx_id"] for r in rows}
    assert [by_offset[o] for o in offsets] == [0, 1, 2, 3, 10, 11, 12, 13, 20, 21, 22, 23]
    # control records take offsets (how many is the broker's business, Redpanda also writes fence
    # records): reported as the gap, never hidden and never turned into missing records
    assert account[0].records == 12 and account[0].gap == account[0].high - 12 > 0
    assert account[0].eof
