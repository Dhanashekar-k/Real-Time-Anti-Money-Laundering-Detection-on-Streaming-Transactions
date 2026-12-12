"""ops/latency_table.py with a fake consumer: one row per record, partition and offset kept (B01.5).

The real broker version is `tests/integration/test_latency_table_kafka.py`.
"""

import json
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest

from ops import latency_table as lt

pytestmark = pytest.mark.unit


class Err:
    def __init__(self, code: int) -> None:
        self._code = code

    def code(self) -> int:
        return self._code


class Msg:
    def __init__(self, partition: int, offset: int, value: bytes = b"", err: Any = None) -> None:
        self._p, self._o, self._v, self._e = partition, offset, value, err

    def partition(self) -> int:
        return self._p

    def offset(self) -> int:
        return self._o

    def value(self) -> bytes:
        return self._v

    def error(self) -> Any:
        return self._e


class Meta:
    def __init__(self, n: int) -> None:
        self.partitions = {i: object() for i in range(n)}


class FakeConsumer:
    """Serves `log[partition] = [value, ...]` in chunks, EOF after each partition's last record."""

    def __init__(self, log: dict[int, list[bytes]], low: int = 0, chunk: int = 3) -> None:
        self.log, self.low, self.chunk = log, low, chunk
        self.cursor = {p: low for p in log}
        self.eof_sent: set[int] = set()
        self.assigned: list[Any] = []

    def list_topics(self, topic: str, timeout: float) -> Any:
        return type("T", (), {"topics": {topic: Meta(len(self.log))}})()

    def get_watermark_offsets(self, tp: Any, timeout: float) -> tuple[int, int]:
        return self.low, self.low + len(self.log[tp.partition])

    def assign(self, tps: list[Any]) -> None:
        self.assigned = tps

    def consume(self, n: int, timeout: float) -> list[Msg]:
        out: list[Msg] = []
        for p, values in self.log.items():
            at = self.cursor[p] - self.low
            take = values[at : at + self.chunk]
            for i, v in enumerate(take):
                out.append(Msg(p, self.cursor[p] + i, v))
            self.cursor[p] += len(take)
            if self.cursor[p] - self.low >= len(values) and p not in self.eof_sent:
                self.eof_sent.add(p)
                out.append(Msg(p, self.cursor[p], err=Err(lt.PARTITION_EOF)))
        return out

    def position(self, tps: list[Any]) -> list[Any]:
        for t in tps:
            t.offset = self.cursor[t.partition]
        return tps


def encode(tx_id: int, p: int, **extra: Any) -> bytes:
    base = {
        "tx_id": tx_id, "event_ts_ms": 1_000 * tx_id, "replay_emit_ts_ms": 10 + tx_id,
        "connector_ts_ms": 20 + tx_id, "features_ts_ms": 30 + tx_id,
        "scorer_recv_ts_ms": 40 + tx_id, "scored_ts_ms": 50 + tx_id,
    }  # fmt: skip
    return json.dumps({**base, **extra}).encode()


def decode(b: bytes) -> dict[str, Any]:
    return json.loads(b)


def log() -> dict[int, list[bytes]]:
    return {
        0: [encode(i, 0) for i in (1, 2, 3, 4, 5, 6, 7)],
        1: [encode(i, 1) for i in (10, 11)],
        2: [],  # an empty partition is a partition, and is reported
        3: [encode(i, 3) for i in (20, 21, 22)],
    }


def test_every_record_is_returned_once_with_its_partition_and_offset() -> None:
    rows, account = lt.read_scores(FakeConsumer(log()), "tx.scores", decode)
    assert len(rows) == 12
    got = {(r["src_partition"], r["src_offset"]): r["tx_id"] for r in rows}
    assert len(got) == 12  # no (partition, offset) twice
    expected = {(p, o): json.loads(v)["tx_id"] for p, vs in log().items() for o, v in enumerate(vs)}
    assert got == expected


def test_the_per_partition_account_covers_every_partition_including_the_empty_one() -> None:
    _, account = lt.read_scores(FakeConsumer(log()), "tx.scores", decode)
    assert [(a.partition, a.records, a.low, a.high, a.gap) for a in account] == [
        (0, 7, 0, 7, 0), (1, 2, 0, 2, 0), (2, 0, 0, 0, 0), (3, 3, 0, 3, 0),
    ]  # fmt: skip
    assert [a.last_offset for a in account] == [6, 1, None, 2]


def test_a_log_that_starts_above_zero_keeps_the_real_offsets() -> None:
    rows, account = lt.read_scores(
        FakeConsumer({0: [encode(1, 0), encode(2, 0)]}, low=40), "t", decode
    )
    assert sorted(r["src_offset"] for r in rows) == [40, 41]
    assert account[0].low == 40 and account[0].gap == 0


def test_a_partition_that_never_ends_is_an_error_not_a_short_table() -> None:
    class Stuck(FakeConsumer):
        def consume(self, n: int, timeout: float) -> list[Msg]:
            return [
                m for m in super().consume(n, timeout) if m.partition() != 1 or m.error() is None
            ]

    with pytest.raises(lt.ReadIncomplete, match="partitions read in time"):
        lt.read_scores(Stuck(log()), "tx.scores", decode, timeout_s=0.05)


def test_a_consumer_that_stops_below_the_high_offset_is_an_error() -> None:
    class Short(FakeConsumer):
        def position(self, tps: list[Any]) -> list[Any]:
            for t in tps:
                t.offset = 0
            return tps

    with pytest.raises(lt.ReadIncomplete, match="before their high offset"):
        lt.read_scores(Short(log()), "tx.scores", decode)


def test_rows_join_the_alert_time_by_tx_id_and_keep_duplicates() -> None:
    recs = [
        {**decode(encode(5, 0)), "src_partition": 1, "src_offset": 0},
        {**decode(encode(5, 0)), "src_partition": 0, "src_offset": 9},  # an ALO duplicate
        {**decode(encode(6, 0)), "src_partition": 0, "src_offset": 3},
    ]
    rows = lt.build_rows(recs, {5: 777})
    assert [(r["src_partition"], r["src_offset"]) for r in rows] == [(0, 3), (0, 9), (1, 0)]
    assert [r["alert_ts_ms"] for r in rows] == [None, 777, 777]
    assert all(r["predicted_watermark_wait_ms"] is None for r in rows)
    assert all(set(r) == set(lt.COLUMNS) for r in rows)


def test_a_predictor_fills_the_prediction_column() -> None:
    recs = [{**decode(encode(5, 0)), "src_partition": 0, "src_offset": 0}]
    rows = lt.build_rows(recs, {}, predictor=lambda row: float(row["event_ts_ms"]) / 10)
    assert rows[0]["predicted_watermark_wait_ms"] == 500.0


def test_the_parquet_has_exactly_the_documented_columns_and_nullable_ints(tmp_path: Path) -> None:
    recs = [
        {**decode(encode(5, 0, replay_emit_ts_ms=None, scorer_recv_ts_ms=None)),
         "src_partition": 0, "src_offset": 0}
    ]  # fmt: skip
    path = tmp_path / "run" / "latency.parquet"
    lt.write_parquet(lt.build_rows(recs, {}), path)
    table = pq.read_table(path)
    assert table.column_names == list(lt.COLUMNS)
    assert table.num_rows == 1
    assert table.column("replay_emit_ts_ms").to_pylist() == [None]
    assert table.column("alert_ts_ms").to_pylist() == [None]
    assert str(table.schema.field("tx_id").type) == "int64"
