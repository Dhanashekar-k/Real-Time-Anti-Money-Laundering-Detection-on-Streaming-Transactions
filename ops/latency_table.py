"""The per-record latency table of a run (P2-B01.5): one row per record of `tx.scores`.

    uv run python -m ops.latency_table --run <id> [--prefix <topic prefix>] [--db <database>]
    make latency-table RUN=<id>

Reads `<prefix>tx.scores` with a `read_committed` consumer from the first offset of EVERY partition
to its end, keeps each record's source `(partition, offset)`, joins the alert service's database by
`tx_id` for `alert_ts_ms`, and writes `results/V2/b01/<run>/latency.parquet` (columns in
`COLUMNS`) and `latency_read.json` (records and offsets per partition, so a partition that was
not read or that came up short is visible). A tx_id can appear twice (at-least-once duplicates):
every record is a row, none is dropped or merged.

v1 had only aggregates (`alerts.latency_ms`, the matrix's percentiles) and `ops/reconcile.py`'s
reader, which keeps `(tx_id, score)` and drops partition, offset and the stamps; this module reuses
that reader's approach (assign every partition from offset 0, stop at partition EOF) and keeps the
rest of each record.

`predicted_watermark_wait_ms` is NULL unless a predictor is given (`--predictor module:function`,
called as `function(row) -> float | None`). The model itself is owner-only
(`ops/latency_model.py`), and so is the choice of what to feed it as partition progress.
"""

from __future__ import annotations

import argparse
import importlib
import json
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "V2" / "b01"
SCORE_SCHEMA_PATH = ROOT / "contracts" / "score.avsc"
PARTITION_EOF = -191  # librdkafka's _PARTITION_EOF

COLUMNS = (
    "tx_id",
    "src_partition",
    "src_offset",
    "event_ts_ms",
    "replay_emit_ts_ms",
    "connector_ts_ms",
    "features_ts_ms",
    "scorer_recv_ts_ms",
    "scored_ts_ms",
    "alert_ts_ms",
    "predicted_watermark_wait_ms",
)


@dataclass(frozen=True)
class PartitionRead:
    """What was read from one partition, against what the broker said it held."""

    partition: int
    low: int  # log start offset when the read began
    high: int  # high watermark when the read began (read_committed: the last stable offset)
    records: int  # records returned
    first_offset: int | None
    last_offset: int | None
    eof: bool  # the consumer reached the end of the partition

    @property
    def gap(self) -> int:
        """Offsets the broker holds that no record came from: transaction markers or compaction.
        Not an error by itself; a scorer producer without transactions gives 0."""
        return (self.high - self.low) - self.records


class ReadIncomplete(RuntimeError):
    """Some partition did not reach its end in time: the table would silently miss records."""


def read_scores(
    consumer: Any,
    topic: str,
    decode: Callable[[bytes], dict[str, Any]],
    timeout_s: float = 600.0,
) -> tuple[list[dict[str, Any]], list[PartitionRead]]:
    """Every record of `topic`, once, with `src_partition` and `src_offset`; plus a per-partition
    account. `consumer` is a `confluent_kafka.Consumer` (`isolation.level=read_committed`,
    `enable.partition.eof=true`, no auto-commit) that has not been assigned yet.

    Raises `ReadIncomplete` if a partition has not reached its end after `timeout_s`, or the
    consumer's position ended below the high offset the broker reported when the read began.
    """
    from confluent_kafka import TopicPartition

    meta = consumer.list_topics(topic, timeout=30).topics[topic]
    parts = sorted(meta.partitions)
    marks = {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30) for p in parts}
    consumer.assign([TopicPartition(topic, p, marks[p][0]) for p in parts])
    rows: list[dict[str, Any]] = []
    seen: dict[int, list[int]] = {p: [] for p in parts}
    done: set[int] = {p for p in parts if marks[p][0] >= marks[p][1]}  # an empty partition
    deadline = time.monotonic() + timeout_s
    while len(done) < len(parts):
        if time.monotonic() > deadline:
            raise ReadIncomplete(f"{topic}: {len(done)}/{len(parts)} partitions read in time")
        for m in consumer.consume(5000, 1.0):
            err = m.error()
            if err is not None:
                if err.code() == PARTITION_EOF:
                    done.add(m.partition())
                    continue
                raise RuntimeError(f"consumer error: {err}")
            record = decode(m.value())
            record["src_partition"], record["src_offset"] = m.partition(), m.offset()
            rows.append(record)
            seen[m.partition()].append(m.offset())
    account = [
        PartitionRead(
            p,
            marks[p][0],
            marks[p][1],
            len(seen[p]),
            min(seen[p]) if seen[p] else None,
            max(seen[p]) if seen[p] else None,
            p in done,
        )  # fmt: skip
        for p in parts
    ]
    where = consumer.position([TopicPartition(topic, p) for p in parts])
    short = [
        t.partition
        for t in where
        if marks[t.partition][1] > marks[t.partition][0] and t.offset < marks[t.partition][1]
    ]  # an empty partition has no position (-1001) and nothing to read
    if short:  # the consumer's position, not the last record's offset: markers hold offsets too
        raise ReadIncomplete(f"{topic}: partitions {short} stopped before their high offset")
    return rows, account


def build_rows(
    records: Sequence[Mapping[str, Any]],
    alert_ts: Mapping[int, int],
    predictor: Callable[[dict[str, Any]], float | None] | None = None,
) -> list[dict[str, Any]]:
    """The table's rows in (partition, offset) order. `alert_ts` maps tx_id to `alert_ts_ms`."""
    out = []
    for r in sorted(records, key=lambda r: (r["src_partition"], r["src_offset"])):
        row = {
            c: r.get(c) for c in COLUMNS if c not in ("alert_ts_ms", "predicted_watermark_wait_ms")
        }
        row["alert_ts_ms"] = alert_ts.get(r["tx_id"])
        row["predicted_watermark_wait_ms"] = None
        if predictor is not None:
            row["predicted_watermark_wait_ms"] = predictor(row)
        out.append(row)
    return out


def write_parquet(rows: Sequence[Mapping[str, Any]], path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema(
        [(c, pa.float64() if c == "predicted_watermark_wait_ms" else pa.int64()) for c in COLUMNS]
    )
    table = pa.table({c: [r[c] for r in rows] for c in COLUMNS}, schema=schema)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path, compression="zstd")


def fetch_alert_ts(pool: Any) -> dict[int, int]:
    """`alerts.tx_id -> alert_ts_ms` from the run's database (`tx_id` is unique there)."""
    with pool.connection() as conn:
        return {int(t): int(a) for t, a in conn.execute("SELECT tx_id, alert_ts_ms FROM alerts")}


def make_consumer(brokers: str) -> Any:
    from confluent_kafka import Consumer

    from stream.settings import CLIENT_CONFIG

    return Consumer(
        {
            "bootstrap.servers": brokers,
            **CLIENT_CONFIG,
            "group.id": f"latency-table-{time.time_ns()}",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "auto.offset.reset": "earliest",
            "enable.partition.eof": True,
        }
    )


def load_predictor(spec: str) -> Callable[[dict[str, Any]], float | None]:
    module, _, name = spec.partition(":")
    return getattr(importlib.import_module(module), name)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--run", required=True)
    parser.add_argument("--prefix", default="", help="topic prefix of the run (scratch topics)")
    parser.add_argument("--db", help="the run's alerts database; omitted: alert_ts_ms stays null")
    parser.add_argument("--brokers")
    parser.add_argument("--timeout", type=float, default=600.0)
    parser.add_argument("--predictor", help="module:function, called as f(row) -> float | None")
    parser.add_argument("--out-dir", type=Path)
    args = parser.parse_args(argv)

    from batch.spark import common
    from services.common import avro_wire, db
    from stream.settings import BROKERS, SCHEMA_REGISTRY

    topic = f"{args.prefix}tx.scores"
    decoder = avro_wire.Decoder(
        avro_wire.ConfluentRegistry(SCHEMA_REGISTRY), json.loads(SCORE_SCHEMA_PATH.read_text())
    )
    consumer = make_consumer(args.brokers or BROKERS)
    try:
        records, account = read_scores(consumer, topic, decoder.decode, args.timeout)
    finally:
        consumer.close()
    alert_ts: dict[int, int] = {}
    if args.db:
        pool = db.service_pool(dbname=args.db)
        try:
            alert_ts = fetch_alert_ts(pool)
        finally:
            pool.close()
    rows = build_rows(records, alert_ts, load_predictor(args.predictor) if args.predictor else None)
    out = (args.out_dir or RESULTS) / args.run
    write_parquet(rows, out / "latency.parquet")
    doc = {
        "run": args.run,
        "topic": topic,
        "rows": len(rows),
        "distinct_tx_ids": len({r["tx_id"] for r in rows}),
        "rows_with_alert": sum(r["alert_ts_ms"] is not None for r in rows),
        "alerts_db": args.db,
        "predictor": args.predictor,
        "partitions": [asdict(a) | {"gap": a.gap} for a in account],
        "columns": list(COLUMNS),
        **common.provenance(),
    }
    (out / "latency_read.json").write_text(json.dumps(doc, indent=1) + "\n")
    print(f"{len(rows)} records from {len(account)} partitions -> {out / 'latency.parquet'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
