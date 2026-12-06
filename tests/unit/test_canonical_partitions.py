"""M04: each bank's connector writes only its own range of `tx.canonical` partitions (D57).

Why (results/M04/hi_small/preflight_skew.json): with the default key hash both banks land in every
partition and the two connectors drain at different speeds, so a partition holds records hours out
of event-time order. No record was out of order WITHIN a bank, only across banks. If a partition
only ever receives one bank, its event times are monotone and Flink's per-split watermarks plus the
minimum across splits absorb the skew at any replay speed.

The within-bank order survives only if every output partition is fed by ONE input partition: the
replayer keys `bank_<x>.raw` by sender_key with librdkafka's CRC32 partitioner, so
`crc32(key) % input_partitions` is the input partition; the connector writes to
`first + crc32(key) % count`. When `count` is a multiple of the input partition count, the output
partition determines the input partition, so no two input partitions share an output partition.
"""

import json
import re
import zlib
from pathlib import Path
from typing import Any

import pytest
from prometheus_client import CollectorRegistry

from stream.connectors.engine import ConfigError, canonical_partition, load_config
from stream.connectors.run import BatchProcessor, Metrics, check_partition_layout
from stream.replayer import render

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
BANKS = ROOT / "connectors" / "banks"
ROW = {
    "tx_id": 41,
    "event_ts_ms": 1661991600000,
    "sender_bank": "10",
    "sender_account": "ACC1",
    "receiver_bank": "20",
    "receiver_account": "ACC2",
    "payment_currency": "EUR",
    "amount_paid_minor": 12345,
    "receiving_currency": "EUR",
    "amount_received_minor": 12345,
    "payment_format": "WIRE",
}


def keys(n: int) -> list[bytes]:
    return [f"070:{i:09X}".encode() for i in range(n)]


# --- the partition function -------------------------------------------------------------------


def test_partition_is_inside_the_range_and_uses_every_partition_of_it() -> None:
    seen = {canonical_partition(k, 6, 6) for k in keys(2000)}
    assert seen == set(range(6, 12))


def test_partition_is_stable_for_a_key() -> None:
    assert canonical_partition(b"10:ACC1", 0, 6) == canonical_partition(b"10:ACC1", 0, 6)
    assert canonical_partition(b"10:ACC1", 0, 6) == zlib.crc32(b"10:ACC1") % 6


def test_output_partition_determines_the_input_partition_when_count_is_a_multiple() -> None:
    # The replayer's input partition is crc32 % 6; the connector's output offset within its range
    # is crc32 % count. With count = 6 (or 12) the first fixes the second.
    for count in (6, 12):
        for key in keys(3000):
            out = canonical_partition(key, 0, count)
            assert out % 6 == zlib.crc32(key) % 6


def test_one_output_partition_is_fed_by_exactly_one_input_partition() -> None:
    fed: dict[int, set[int]] = {}
    for key in keys(5000):
        fed.setdefault(canonical_partition(key, 6, 6), set()).add(zlib.crc32(key) % 6)
    assert all(len(inputs) == 1 for inputs in fed.values())


def test_a_range_that_is_not_a_multiple_of_the_input_partitions_mixes_them() -> None:
    # Documents why check_partition_layout refuses it: 4 output partitions over 6 input partitions.
    fed: dict[int, set[int]] = {}
    for key in keys(5000):
        fed.setdefault(canonical_partition(key, 0, 4), set()).add(zlib.crc32(key) % 6)
    assert any(len(inputs) > 1 for inputs in fed.values())


# --- the configuration ------------------------------------------------------------------------


def _doc(**output: Any) -> dict[str, Any]:
    import yaml

    doc = yaml.safe_load((BANKS / "bank_b.yaml").read_text())
    doc.pop("output", None)
    if output:
        doc["output"] = output
    return doc


def test_a_bank_without_an_output_section_has_no_range() -> None:
    assert load_config(_doc()).canonical_partitions is None


def test_the_range_is_read_from_the_bank_file() -> None:
    cfg = load_config(_doc(canonical_partitions={"first": 6, "count": 6}))
    assert cfg.canonical_partitions == (6, 6)


@pytest.mark.parametrize(
    "bad",
    [
        {"first": -1, "count": 6},
        {"first": 0, "count": 0},
        {"first": 0, "count": -2},
        {"first": "0", "count": 6},
        {"first": 0},
        {"count": 6},
        {"first": 0, "count": 6, "extra": 1},
        {"first": True, "count": 6},
        6,
    ],
)
def test_a_bad_range_is_a_config_error(bad: Any) -> None:
    with pytest.raises(ConfigError, match="canonical_partitions"):
        load_config(_doc(canonical_partitions=bad))


def test_an_unknown_output_key_is_a_config_error() -> None:
    with pytest.raises(ConfigError, match="output"):
        load_config(_doc(canonical_partitions={"first": 0, "count": 6}, topic="x"))


def test_the_bank_files_have_disjoint_ranges_inside_the_topic() -> None:
    from stream import banks

    topics = (ROOT / "infra" / "compose" / "topics.sh").read_text()
    minimum = int(re.search(r'"tx\.canonical\s+(\d+)\s', topics).group(1))  # type: ignore[union-attr]
    total = banks.load().canonical_partitions()  # what `make topics` creates or grows it to
    assert total >= minimum
    taken: dict[int, str] = {}
    for path in sorted(BANKS.glob("bank_*.yaml")):
        cfg = load_config(path)
        assert cfg.canonical_partitions is not None, f"{path.name} has no canonical_partitions"
        first, count = cfg.canonical_partitions
        assert first + count <= total, f"{path.name} runs past tx.canonical's {total} partitions"
        for p in range(first, first + count):
            assert p not in taken, f"partition {p}: {path.name} and {taken[p]} overlap"
            taken[p] = path.name
    assert load_config(BANKS / "bank_a.yaml").canonical_partitions == (0, 6)
    assert load_config(BANKS / "bank_b.yaml").canonical_partitions == (6, 6)
    assert load_config(BANKS / "bank_c.yaml").canonical_partitions == (12, 6)
    assert total == 18


# --- what the connector does with it ----------------------------------------------------------


class _Producer:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.pending: list[Any] = []

    def produce(self, topic: str, key: bytes, value: bytes, on_delivery: Any, **kw: Any) -> None:
        self.sent.append({"topic": topic, "key": key, "partition": kw.get("partition")})
        self.pending.append(on_delivery)

    def poll(self, _t: float) -> int:
        return 0

    def flush(self, _t: float | None = None) -> int:
        for cb in self.pending:
            cb(None, None)
        self.pending = []
        return 0


class _Consumer:
    def commit(self, offsets: list[Any], asynchronous: bool = True) -> None:
        pass


class _Msg:
    def __init__(self, value: bytes, offset: int) -> None:
        self._v, self._o = value, offset

    def error(self) -> None:
        return None

    def value(self) -> bytes:
        return self._v

    def offset(self) -> int:
        return self._o

    def partition(self) -> int:
        return 0

    def topic(self) -> str:
        return "bank_b.raw"

    def key(self) -> bytes:
        return b"k"

    def headers(self) -> None:
        return None


def _processor(cfg: Any) -> tuple[BatchProcessor, _Producer]:
    producer = _Producer()
    processor = BatchProcessor(
        cfg=cfg,
        serialize=lambda rec: json.dumps(rec).encode(),
        producer=producer,
        consumer=_Consumer(),
        metrics=Metrics("B", CollectorRegistry()),
        now_ms=lambda: 1,
    )
    return processor, producer


def test_canonical_records_go_to_the_banks_range_and_dlq_records_do_not() -> None:
    processor, producer = _processor(load_config(BANKS / "bank_b.yaml"))
    msgs = [
        _Msg(render.render_bank_b({**ROW, "tx_id": i, "sender_account": f"A{i}"}), i)
        for i in range(200)
    ]
    msgs.append(_Msg(b"{not json", 999))
    processor.process(msgs)
    canonical = [s for s in producer.sent if s["topic"] == "tx.canonical"]
    dlq = [s for s in producer.sent if s["topic"] == "tx.dlq"]
    assert len(canonical) == 200 and len(dlq) == 1
    assert {s["partition"] for s in canonical} <= set(range(6, 12))
    assert len({s["partition"] for s in canonical}) > 1
    assert dlq[0]["partition"] is None  # the DLQ keeps the default partitioner
    for s in canonical:
        assert s["partition"] == canonical_partition(s["key"], 6, 6)


def test_a_bank_without_a_range_still_uses_the_default_partitioner() -> None:
    cfg = load_config(_doc())
    processor, producer = _processor(cfg)
    processor.process([_Msg(render.render_bank_b(ROW), 1)])
    assert producer.sent[0]["partition"] is None


# --- the start-up check -----------------------------------------------------------------------


def test_layout_accepts_the_real_layout() -> None:
    check_partition_layout((6, 6), input_partitions=6, canonical_partitions=12)
    check_partition_layout((0, 6), input_partitions=6, canonical_partitions=12)
    check_partition_layout((0, 6), input_partitions=3, canonical_partitions=12)  # a smaller bank
    check_partition_layout(None, input_partitions=6, canonical_partitions=12)


def test_layout_refuses_a_range_past_the_end_of_the_topic() -> None:
    with pytest.raises(RuntimeError, match="partitions"):
        check_partition_layout((8, 6), input_partitions=6, canonical_partitions=12)


def test_layout_refuses_a_range_that_is_not_a_multiple_of_the_input_partitions() -> None:
    with pytest.raises(RuntimeError, match="multiple"):
        check_partition_layout((0, 4), input_partitions=6, canonical_partitions=12)
