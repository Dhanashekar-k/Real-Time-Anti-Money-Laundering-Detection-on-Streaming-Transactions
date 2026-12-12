"""Replay the lake's transactions as the banks' native records onto `bank_a.raw` / `bank_b.raw`
(and `bank_c.raw` with `--owners 3`, M10).

    make replay DS=hi_small FROM=2022-09-01 TO=2022-09-02 ASAP=1
    uv run python -m stream.replayer.replayer --ds hi_small --from 2022-09-01 --to 2022-09-02 \
        --speedup 1440

Rows are read one UTC day at a time through PyIceberg with an explicit column allow-list
(`columns.SELECTED_FIELDS`: no label, no split), sorted by `(event_ts_ms, tx_id)` (a scan does not
keep that order across data files, D53), checked, rendered in the owner bank's format and produced
keyed by the sender account. The header `replay_emit_ts_ms` carries the wall-clock emit time.

Pacing: `--speedup S` (wall time = start + (event time - first event time) / S, so 1440 is one day
per minute), `--rate R` (a fixed messages per second), or `--asap`. `--bank A|B` shards the stream
for throughput (M9): each process then still emits in `tx_id` order for its bank.

`--jitter-seed N` (P2-B01, off by default) spreads the EMISSION of the records of each event minute
deterministically over that minute: every record gets an offset in [0, 60 s) from a hash of
(seed, tx_id), the minute's records are emitted in offset order and paced as if they were due at
minute start + offset. Event times, payloads and the set of records do not change, only the order
and the wall-clock time they leave in. `make parity` and `make restart-test` never pass it (their
parsers refuse it), so parity stays exact.

The range is half open at UTC midnight: `--from 2022-09-01 --to 2022-09-02` is one day.
Writes `results/M03/<ds>/replay_<run>.json`.
"""

from __future__ import annotations

import argparse
import hashlib
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import ROUND_HALF_EVEN, Decimal
from typing import Any, Protocol

import pyarrow as pa
import pyarrow.compute as pc

from stream.replayer import catalog as catalog_mod
from stream.replayer import owners as owners_mod
from stream.replayer import render
from stream.replayer.columns import SELECTED_FIELDS
from stream.settings import BROKERS, CLIENT_CONFIG, PRODUCER_CONFIG

TOPICS = {"A": "bank_a.raw", "B": "bank_b.raw", "C": "bank_c.raw"}
DAY_MS = 86_400_000
HEADER = "replay_emit_ts_ms"


class OrderError(RuntimeError):
    """A bank's stream would not be in strictly increasing `tx_id` order."""


# --- an induced shift (M08 drift experiment) --------------------------------------------------


@dataclass(frozen=True)
class Shift:
    """Change what ONE bank emits from a UTC day on. The lake and its labels are untouched.

    `amount_scale`: both amounts (minor units) times `factor`, rounded half-even (Decimal: money is
    never a float). `currency_mix`: a fixed share `factor` (0..1) of the bank's rows, picked by a
    hash of tx_id so a repeat run shifts the same rows, is sent with `to` (default EUR) as the
    PAYMENT currency, the amounts unchanged. Spec (`bank` is `A`, `B`, `C`, `bank_a`, ...):
    `bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=3`.
    """

    bank: str
    from_ms: int
    kind: str
    factor: Decimal
    to: str = "EUR"

    KINDS = ("amount_scale", "currency_mix")

    def applies(self, bank: str, event_ts_ms: int) -> bool:
        return bank == self.bank and event_ts_ms >= self.from_ms

    def apply(self, bank: str, row: Mapping[str, Any]) -> Mapping[str, Any]:
        if not self.applies(bank, row["event_ts_ms"]):
            return row
        out = dict(row)
        if self.kind == "amount_scale":
            for key in ("amount_paid_minor", "amount_received_minor"):
                scaled = (Decimal(out[key]) * self.factor).to_integral_value(ROUND_HALF_EVEN)
                out[key] = int(scaled)
        else:  # currency_mix
            if (row["tx_id"] * 2_654_435_761) % 10_000 < int(self.factor * 10_000):
                out["payment_currency"] = self.to
        return out


def parse_shift(text: str) -> Shift:
    """`bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=3[,to=EUR]` -> Shift."""
    fields = dict(part.split("=", 1) for part in text.split(","))
    missing = {"bank", "from_day", "kind", "factor"} - fields.keys()
    extra = fields.keys() - {"bank", "from_day", "kind", "factor", "to"}
    if missing or extra:
        raise ValueError(f"--shift: missing {sorted(missing)}, unknown {sorted(extra)}")
    bank = fields["bank"].removeprefix("bank_").upper()
    if bank not in TOPICS:
        raise ValueError(
            f"--shift bank must be one of {sorted(TOPICS)} (or bank_a, ...), got {fields['bank']!r}"
        )
    if fields["kind"] not in Shift.KINDS:
        raise ValueError(f"--shift kind must be one of {Shift.KINDS}, got {fields['kind']!r}")
    factor = Decimal(fields["factor"])
    if factor <= 0 or (fields["kind"] == "currency_mix" and factor > 1):
        raise ValueError("--shift factor: > 0 (amount_scale) or in (0, 1] (currency_mix)")
    lo, _ = parse_range(fields["from_day"], None)
    return Shift(bank, lo, fields["kind"], factor, fields.get("to", "EUR"))


# --- pacing ---------------------------------------------------------------------------------------


class Pacer:
    """Decides when to emit a message. `wait(event_ts_ms)` blocks until it is due."""

    def __init__(
        self,
        mode: str,
        value: float | None,
        clock: Callable[[], float],
        sleep: Callable[[float], None],
    ) -> None:
        self.mode, self.value, self._clock, self._sleep = mode, value, clock, sleep
        self._start: float | None = None
        self._first_ts: int | None = None
        self._count = 0

    @classmethod
    def speedup(cls, factor: float, clock=time.monotonic, sleep=time.sleep) -> Pacer:  # noqa: ANN001
        if factor <= 0:
            raise ValueError("speedup must be positive")
        return cls("speedup", factor, clock, sleep)

    @classmethod
    def rate(cls, per_second: float, clock=time.monotonic, sleep=time.sleep) -> Pacer:  # noqa: ANN001
        if per_second <= 0:
            raise ValueError("rate must be positive")
        return cls("rate", per_second, clock, sleep)

    @classmethod
    def asap(cls, clock=time.monotonic, sleep=time.sleep) -> Pacer:  # noqa: ANN001
        return cls("asap", None, clock, sleep)

    def wait(self, event_ts_ms: int) -> None:
        if self.mode == "asap":
            return
        if self._start is None:
            self._start, self._first_ts = self._clock(), event_ts_ms
        if self.mode == "speedup":
            due = self._start + (event_ts_ms - self._first_ts) / 1000.0 / self.value
        else:
            due = self._start + self._count / self.value
        self._count += 1
        delay = due - self._clock()
        if delay > 0:
            self._sleep(delay)


# --- jitter (P2-B01) -----------------------------------------------------------------------------

JITTER_WINDOW_MS = 60_000


def jitter_offset_ms(seed: int, tx_id: int) -> int:
    """The record's emission offset inside its event minute: a pure function of (seed, tx_id).

    blake2b, not `hash()`: Python's string hash is salted per process, and a seed must give the
    same spread in every process and on every machine."""
    digest = hashlib.blake2b(f"{seed}:{tx_id}".encode(), digest_size=8).digest()
    return int.from_bytes(digest, "big") % JITTER_WINDOW_MS


def jitter_plan(
    event_ts_ms: Sequence[int], tx_ids: Sequence[int], seed: int
) -> tuple[list[int], list[int]]:
    """(emission order as indexes, the time each record is paced at), for one sorted day.

    A record is paced at its event minute's start plus its offset, so no record leaves its minute
    and the pacing times along the emission order never decrease. Equal offsets go by tx_id."""
    paced = [
        (t // JITTER_WINDOW_MS) * JITTER_WINDOW_MS + jitter_offset_ms(seed, i)
        for t, i in zip(event_ts_ms, tx_ids, strict=True)
    ]
    order = sorted(range(len(paced)), key=lambda k: (paced[k], tx_ids[k]))
    return order, paced


# --- date range and ordering ----------------------------------------------------------------------


def _midnight_ms(text: str) -> int:
    try:
        day = datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=UTC)
    except ValueError:
        raise ValueError(f"expected a date like 2022-09-01, got {text!r}") from None
    return int(day.timestamp()) * 1000


def parse_range(frm: str | None, to: str | None) -> tuple[int | None, int | None]:
    """`--from`/`--to` (UTC dates, half open) as epoch millis; None where not given."""
    lo = _midnight_ms(frm) if frm else None
    hi = _midnight_ms(to) if to else None
    if lo is not None and hi is not None and hi <= lo:
        raise ValueError(f"--to {to} must be after --from {frm}")
    return lo, hi


def day_slices(lo_ms: int, hi_ms: int) -> list[tuple[int, int]]:
    """Split [lo, hi) at UTC midnights."""
    slices: list[tuple[int, int]] = []
    start = lo_ms
    while start < hi_ms:
        end = min((start // DAY_MS + 1) * DAY_MS, hi_ms)
        slices.append((start, end))
        start = end
    return slices


def count_order_violations(ts: Sequence[int], ids: Sequence[int]) -> tuple[int, int]:
    """(event time went backwards, tx_id did not increase) along the sequence."""
    back = bad = 0
    for i in range(1, len(ts)):
        if ts[i] < ts[i - 1]:
            back += 1
        if ids[i] <= ids[i - 1]:
            bad += 1
    return back, bad


def sort_table(table: pa.Table) -> pa.Table:
    """The total order of D06: `(event_ts_ms, tx_id)`."""
    return table.sort_by([("event_ts_ms", "ascending"), ("tx_id", "ascending")])


# --- sinks ----------------------------------------------------------------------------------------


@dataclass(slots=True)
class Message:
    topic: str
    key: bytes
    value: bytes
    headers: list[tuple[str, bytes]]


class Sink(Protocol):
    def produce(
        self, topic: str, key: bytes, value: bytes, headers: list[tuple[str, bytes]]
    ) -> None: ...

    def flush(self) -> None: ...


@dataclass
class ListSink:
    """Keeps every message in memory (tests, `--dry-run`)."""

    messages: list[Message] = field(default_factory=list)
    flushed: bool = False

    def produce(
        self, topic: str, key: bytes, value: bytes, headers: list[tuple[str, bytes]]
    ) -> None:
        self.messages.append(Message(topic, key, value, headers))

    def flush(self) -> None:
        self.flushed = True


class CountingSink:
    """`--dry-run`: renders everything, sends nothing, keeps only counts."""

    def __init__(self) -> None:
        self.count = 0
        self.bytes = 0

    def produce(
        self, topic: str, key: bytes, value: bytes, headers: list[tuple[str, bytes]]
    ) -> None:
        self.count += 1
        self.bytes += len(value)

    def flush(self) -> None:
        pass


class KafkaSink:
    """confluent-kafka producer with the manual's settings; fails loudly on a lost message."""

    def __init__(self, brokers: str) -> None:
        from confluent_kafka import Producer

        self._producer = Producer(
            {"bootstrap.servers": brokers, **CLIENT_CONFIG, **PRODUCER_CONFIG}
        )
        self.delivered = 0
        self.errors: list[str] = []

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self.errors.append(str(err))
        else:
            self.delivered += 1

    def produce(
        self, topic: str, key: bytes, value: bytes, headers: list[tuple[str, bytes]]
    ) -> None:
        while True:
            try:
                self._producer.produce(
                    topic, value=value, key=key, headers=headers, on_delivery=self._on_delivery
                )
                break
            except BufferError:
                self._producer.poll(0.05)
        self._producer.poll(0)

    def flush(self) -> None:
        self._producer.flush()
        if self.errors:
            raise RuntimeError(
                f"{len(self.errors)} message(s) not delivered, first: {self.errors[0]}"
            )


# --- the replay -----------------------------------------------------------------------------------


def _wall_ms() -> int:
    return time.time_ns() // 1_000_000


def replay(
    table: Any,
    sink: Sink,
    pacer: Pacer,
    *,
    lo_ms: int,
    hi_ms: int,
    banks: Sequence[str] | None = None,
    now_ms: Callable[[], int] = _wall_ms,
    topics: Mapping[str, str] = TOPICS,
    max_messages: int | None = None,
    on_emit: Callable[[str, int], None] | None = None,
    shift: Shift | None = None,
    owners: int = 2,
    jitter_seed: int | None = None,
) -> dict[str, Any]:
    """Emit [lo, hi) from `table` (a PyIceberg table or anything with its `scan` call).

    `owners` 2 uses the lake's `owner_bank_id`; 3 recomputes it from `sender_bank` (D87 b).

    `max_messages` stops after exactly that many messages in total order (a deterministic slice for
    benchmarks and repeat-replay tests); later days are then not scanned. `on_emit(bank,
    event_ts_ms)` is called after each message is handed to the sink (metrics).

    `jitter_seed` (None = off, the default and the only mode parity uses) spreads the emission
    inside each event minute, see the module docstring; `max_messages` then takes a prefix of the
    spread order.
    """
    if max_messages is not None and max_messages <= 0:
        raise ValueError("max_messages must be positive")
    all_banks = owners_mod.bank_names(owners)  # also refuses an unsupported `owners`
    banks = all_banks if banks is None else banks  # None: every bank this `owners` has
    unknown = set(banks) - set(all_banks)
    if unknown:
        raise ValueError(f"banks {sorted(unknown)} do not exist with --owners {owners}")
    done = False
    messages = {b: 0 for b in banks}
    first: dict[str, int] = {}
    last: dict[str, int] = {}
    slices = empty = out_of_order = 0
    last_global: int | None = None
    for start, end in day_slices(lo_ms, hi_ms):
        if done:
            break
        slices += 1
        scan = table.scan(
            row_filter=f"event_ts_ms >= {start} AND event_ts_ms < {end}",
            selected_fields=SELECTED_FIELDS,
        )
        day = scan.to_arrow()
        if day.num_rows == 0:
            empty += 1
            continue
        back, bad = count_order_violations(
            day.column("event_ts_ms").to_pylist(), day.column("tx_id").to_pylist()
        )
        if back or bad:
            out_of_order += 1
        day = sort_table(day)
        # D06: tx_id is the position in (event_ts_ms, tx_id) order, so after the sort it must
        # increase over ALL banks. Checked before the bank filter, or sharding would hide a break.
        ids = day.column("tx_id").to_pylist()
        if (last_global is not None and ids[0] <= last_global) or any(
            b <= a for a, b in zip(ids, ids[1:], strict=False)
        ):
            raise OrderError(
                f"tx_id is not strictly increasing in time order near day starting {start}"
            )
        last_global = ids[-1]
        if owners != 2:  # D87 b: the owner is decided here, from the sender's bank code only
            names = [
                owners_mod.owner_bank_id(b, owners) for b in day.column("sender_bank").to_pylist()
            ]
            at = day.schema.get_field_index("owner_bank_id")
            day = day.set_column(at, "owner_bank_id", pa.array(names, type=pa.string()))
        if (len(banks) < 2) if owners == 2 else (set(banks) != set(all_banks)):
            day = day.filter(pc.is_in(day.column("owner_bank_id"), value_set=pa.array(list(banks))))
            if day.num_rows == 0:
                empty += 1
                continue
        columns = {name: day.column(name).to_pylist() for name in SELECTED_FIELDS}
        row_owners = columns["owner_bank_id"]
        if jitter_seed is None:
            emit_order: Sequence[int] = range(day.num_rows)
            paced_at = None
        else:  # the strictly-increasing check above ran on the sorted day, before any spreading
            emit_order, paced_at = jitter_plan(
                columns["event_ts_ms"], columns["tx_id"], jitter_seed
            )
        for i in emit_order:
            row = {name: values[i] for name, values in columns.items()}
            bank = row_owners[i]
            tx_id = row["tx_id"]
            if jitter_seed is None:
                if bank in last and tx_id <= last[bank]:
                    raise OrderError(
                        f"bank {bank}: tx_id {tx_id} follows {last[bank]} (not strictly increasing)"
                    )
                last[bank] = tx_id
                first.setdefault(bank, tx_id)
            else:  # emitted out of tx_id order on purpose: first and last are the min and max
                last[bank] = max(last.get(bank, tx_id), tx_id)
                first[bank] = min(first.get(bank, tx_id), tx_id)
            if shift is not None:
                row = dict(shift.apply(bank, row))
            pacer.wait(row["event_ts_ms"] if paced_at is None else paced_at[i])
            sink.produce(
                topics[bank],
                f"{row['sender_bank']}:{row['sender_account']}".encode(),
                render.render(bank, row),
                [(HEADER, str(now_ms()).encode())],
            )
            messages[bank] += 1
            if on_emit is not None:
                on_emit(bank, row["event_ts_ms"])
            if max_messages is not None and sum(messages.values()) >= max_messages:
                done = True
                break
    sink.flush()
    return {
        "messages": messages,
        "total_messages": sum(messages.values()),
        "first_tx_id": first,
        "last_tx_id": last,
        "range_ms": [lo_ms, hi_ms],
        "slices": slices,
        "empty_slices": empty,
        "slices_out_of_order_before_sort": out_of_order,
    }


# --- command line ---------------------------------------------------------------------------------


def _table_bounds(table: Any) -> tuple[int, int]:
    """First and last event time of the table (a one-column read)."""
    column = table.scan(selected_fields=("event_ts_ms",)).to_arrow().column("event_ts_ms")
    return int(pc.min(column).as_py()), int(pc.max(column).as_py())


_ERRORS: Any = None


def _count_error(code: str) -> None:
    if _ERRORS is not None:
        _ERRORS.labels(code=code).inc()


def _serve_metrics(port: int) -> Callable[[str, int], None]:
    """Start /metrics; returns the `on_emit` hook. `replayer_event_time_ms` is the event time of the
    last message sent: the dashboard's watermark lag is that minus Flink's watermark."""
    from prometheus_client import Counter, Gauge, start_http_server

    global _ERRORS
    out = Counter("records_out_total", "messages handed to the producer", ["bank"])
    _ERRORS = Counter("errors_total", "errors that ended the replay, by exception class", ["code"])
    event_time = Gauge("replayer_event_time_ms", "event time of the last message emitted")
    start_http_server(port)

    def on_emit(bank: str, event_ts_ms: int) -> None:
        out.labels(bank=bank).inc()
        event_time.set(event_ts_ms)

    return on_emit


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ds", default="hi_small")
    parser.add_argument("--from", dest="frm", help="UTC date, inclusive (2022-09-01)")
    parser.add_argument("--to", help="UTC date, exclusive")
    pace = parser.add_mutually_exclusive_group(required=True)
    pace.add_argument("--speedup", type=float, help="1440 = one day per minute")
    pace.add_argument("--rate", type=float, help="messages per second")
    pace.add_argument("--asap", action="store_true")
    parser.add_argument("--bank", choices=sorted(TOPICS), help="only this bank's stream")
    parser.add_argument(
        "--owners",
        type=int,
        choices=owners_mod.SUPPORTED,
        default=2,
        help="2 (default): the lake's owner (A or B). 3: owner by md5(sender_bank) mod 3, adding "
        "Bank C (M10, D87); the lake is not rewritten",
    )
    parser.add_argument(
        "--jitter-seed",
        type=int,
        help="spread each event minute's emission deterministically over the minute (P2-B01); "
        "off by default. Never use it for parity: make parity and restart-test do not accept it",
    )
    parser.add_argument("--run", default=datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ"))
    parser.add_argument("--brokers", default=BROKERS)
    parser.add_argument("--dry-run", action="store_true", help="render only; no Kafka")
    parser.add_argument("--topic-prefix", default="", help="scratch topics (tests, benchmarks)")
    parser.add_argument(
        "--max-messages", type=int, help="stop after this many messages (a deterministic slice)"
    )
    parser.add_argument("--out-dir", help="a directory, or s3://bucket/prefix")
    parser.add_argument(
        "--metrics-port", type=int, default=0, help="serve Prometheus /metrics on this port"
    )
    parser.add_argument(
        "--shift",
        help="induce a shift: bank=bank_b,from_day=2022-09-09,kind=amount_scale|currency_mix,"
        "factor=3[,to=EUR]. Changes what the bank sends from that day on; labels are untouched",
    )
    parser.add_argument(
        "--catalog",
        choices=catalog_mod.CATALOG_KINDS,
        help="jdbc: Postgres catalog + file:// warehouse (default; local and kind); "
        "glue: the Glue catalog + S3 warehouse (EKS). Default: $AML_CATALOG or jdbc",
    )
    parser.add_argument("--warehouse", help="jdbc only: the warehouse URI (default $AML_WAREHOUSE)")
    args = parser.parse_args(argv)

    settings = catalog_mod.settings_from(args.catalog, warehouse=args.warehouse)
    if settings.kind == "jdbc":
        common.require_data_root()
    table = catalog_mod.load_raw_table(args.ds, settings)
    lo, hi = parse_range(args.frm, args.to)
    first_ts, last_ts = _table_bounds(table)
    lo = first_ts if lo is None else lo
    hi = last_ts + 1 if hi is None else hi
    if args.bank and args.bank not in owners_mod.bank_names(args.owners):
        parser.error(f"--bank {args.bank} needs --owners 3 (with --owners 2 no row is Bank C's)")
    banks = (args.bank,) if args.bank else owners_mod.bank_names(args.owners)
    if args.speedup is not None:
        pacer = Pacer.speedup(args.speedup)
    elif args.rate is not None:
        pacer = Pacer.rate(args.rate)
    else:
        pacer = Pacer.asap()
    sink: Sink = CountingSink() if args.dry_run else KafkaSink(args.brokers)

    started = time.perf_counter()
    topics = {b: args.topic_prefix + t for b, t in TOPICS.items()}
    on_emit = _serve_metrics(args.metrics_port) if args.metrics_port else None
    shift = parse_shift(args.shift) if args.shift else None
    try:
        summary = replay(
            table, sink, pacer, lo_ms=lo, hi_ms=hi, banks=banks, topics=topics,
            max_messages=args.max_messages, on_emit=on_emit, shift=shift, owners=args.owners,
            jitter_seed=args.jitter_seed,
        )  # fmt: skip
    except Exception as exc:
        _count_error(type(exc).__name__)
        raise
    seconds = time.perf_counter() - started
    doc = {
        "dataset": args.ds,
        "run": args.run,
        "config": {
            "pacing": {"mode": pacer.mode, "value": pacer.value},
            "from": args.frm,
            "to": args.to,
            "banks": list(banks),
            "topics": {b: topics[b] for b in banks},
            "dry_run": args.dry_run,
            "shift": args.shift,
            "owners": args.owners,
            "jitter_seed": args.jitter_seed,
            "brokers": None if args.dry_run else args.brokers,
            "producer": PRODUCER_CONFIG,
            "selected_fields": list(SELECTED_FIELDS),
        },
        **summary,
        "duration_seconds": round(seconds, 3),
        "achieved_messages_per_second": round(summary["total_messages"] / seconds, 1)
        if seconds
        else None,
        **common.provenance(),
    }
    out_dir = (
        common.results_location(args.out_dir)
        if args.out_dir
        else common.ROOT / "results" / "M03" / args.ds
    )
    record = common.result_path(out_dir, f"replay_{args.run}.json")
    doc["catalog"] = settings.kind
    common.write_json(record, doc)
    print(
        f"replayed {summary['total_messages']} messages "
        f"({summary['messages']}) in {seconds:.1f}s -> {record}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
