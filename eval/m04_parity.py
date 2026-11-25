"""Parity of the Flink feature vectors with Spark's `features_tx` (M04, T6, D56).

The gate (D56) is every row fully equal: integers and cent sums exact, floats bit for bit, null
equal to null only, the row sets identical (no missing, extra or duplicate `tx_id`). A difference
is a bug in one implementation or an ambiguity in the spec; nothing here accepts one. Categories
only LABEL a difference so it can be understood quickly:

    null_vs_value   one side null, the other not
    sign_of_zero    -0.0 against 0.0 (bit-different, numerically equal)
    within_1e-12    relative difference of at most 1e-12 (reported, never accepted)
    d42_candidate   a log10 feature one 1e-6 step apart whose exact value sits on a 6-decimal
                    rounding boundary (D42, the one mismatch source that is named in advance)
    value           anything else

The pure part (compare, merge_reports, decode_feature_vector_messages) is unit tested on small
tables
(tests/unit/test_parity_compare.py). The Kafka, Parquet and lake readers at the bottom are used by
tests/parity/run_parity.py and need the stack; they have not been run against a job yet.
"""

from __future__ import annotations

import io
import json
import math
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from decimal import ROUND_FLOOR, Decimal, localcontext
from pathlib import Path
from typing import Any

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
FEATURE_VECTOR_SCHEMA = ROOT / "contracts" / "feature_vector.avsc"
MAX_FIRST_DIFFS = 20
COUNTER_NAMES = ("late_legs", "orphan_halves", "duplicates_dropped")  # the job's operator counters


def counter_failures(
    counters: dict[str, int | None] | None, zero: Sequence[str] = ("late_legs", "orphan_halves")
) -> list[str]:
    """Why the job's operator counters fail a gate (empty = fine).

    A counter that is null or absent is a FAILURE, not a pass: a gate that needs "late is 0" cannot
    be satisfied by a number nobody could read (before the reader was fixed, 0 of 969 samples parsed
    and the gate passed silently). The ones in `zero` must also be exactly 0.
    """
    counters = counters or {}
    why = [
        f"{name} is unreadable (null): the gate cannot show it is 0"
        for name in COUNTER_NAMES
        if counters.get(name) is None
    ]
    why += [f"{name} = {counters[name]} (must be 0)" for name in zero if counters.get(name)]
    return why


MAX_EXAMPLES = 10
RELATIVE_TOLERANCE = 1e-12  # only to LABEL a near miss
D42_STEP = 1e-6


@dataclass
class Vectors:
    """Feature vectors as arrays: one row per transaction, one column per feature name.

    `null[i, j]` says feature j of row i is null; the number under a null is ignored.
    `amount_paid_usd_cents` is optional and only used to classify a log10 difference (D42).
    """

    tx_id: np.ndarray  # int64 (N,)
    values: np.ndarray  # float64 (N, F)
    null: np.ndarray  # bool (N, F)
    amount_paid_usd_cents: np.ndarray | None = None  # int64 (N,)

    def __len__(self) -> int:
        return int(self.tx_id.shape[0])


# --- D42: the named mismatch source ----------------------------------------------------------


def rounds_near_boundary(x: float, max_ulps: int = 2) -> bool:
    """True if the exact value of `x` is within `max_ulps` ulps of a half-way point (6th decimal).

    The D42 rounding takes the exact decimal expansion of the double and rounds it to 6 places with
    ROUND_HALF_EVEN; an engine whose log10 is one ulp away rounds the other way only for a value
    this close to a half-way point.
    """
    with localcontext() as ctx:
        ctx.prec = 80
        scaled = Decimal(x) * Decimal(10) ** 6
        fraction = scaled - scaled.to_integral_value(rounding=ROUND_FLOOR)
        distance = abs(fraction - Decimal("0.5"))
        tolerance = Decimal(math.ulp(x)) * Decimal(10) ** 6 * max_ulps
        return distance <= tolerance


def is_d42_candidate(amount_paid_usd_cents: int, flink: float, spark: float) -> bool:
    """A log10 difference of exactly one rounding step on a value that sits on a boundary."""
    if abs(abs(flink - spark) - D42_STEP) > 1e-9:
        return False
    return rounds_near_boundary(math.log10(1 + amount_paid_usd_cents / 100.0))


# --- the comparison --------------------------------------------------------------------------


def _bits(a: np.ndarray) -> np.ndarray:
    return np.ascontiguousarray(a, dtype=np.float64).view(np.int64)


def _cell(value: float, null: bool) -> float | None:
    return None if null else float(value)


def compare(flink: Vectors, spark: Vectors, names: Sequence[str]) -> dict[str, Any]:
    """Compare two tables of vectors; a duplicated Flink row keeps its first copy."""
    f = len(names)
    for label, table in (("flink", flink), ("spark", spark)):
        if table.values.shape[1] != f or table.null.shape[1] != f:
            raise ValueError(f"{label} has {table.values.shape[1]} features, expected {f}")

    # --- duplicates inside Flink's output (stable: the first copy is the one kept)
    order = np.argsort(flink.tx_id, kind="stable")
    ids_sorted = flink.tx_id[order]
    is_copy = np.zeros(len(order), dtype=bool)
    is_copy[1:] = ids_sorted[1:] == ids_sorted[:-1]
    start = np.where(~is_copy, np.arange(len(order)), 0)
    first_of_group = np.maximum.accumulate(start) if len(order) else start
    copies = np.flatnonzero(is_copy)
    vals_sorted, null_sorted = flink.values[order], flink.null[order]
    conflicting_ids: set[int] = set()
    if len(copies):
        a, b = copies, first_of_group[copies]
        same = (null_sorted[a] == null_sorted[b]).all(axis=1) & (
            (_bits(vals_sorted[a]) == _bits(vals_sorted[b])) | null_sorted[a]
        ).all(axis=1)
        conflicting_ids = set(ids_sorted[a[~same]].tolist())
    keep = order[~is_copy]
    f_ids, f_vals, f_null = flink.tx_id[keep], flink.values[keep], flink.null[keep]
    f_cents = None if flink.amount_paid_usd_cents is None else flink.amount_paid_usd_cents[keep]

    if len(np.unique(spark.tx_id)) != len(spark.tx_id):
        raise ValueError("the Spark table has a duplicated tx_id")
    common, fi, si = np.intersect1d(f_ids, spark.tx_id, assume_unique=True, return_indices=True)
    missing = np.setdiff1d(spark.tx_id, f_ids)
    extra = np.setdiff1d(f_ids, spark.tx_id)

    row_bad = np.zeros(len(common), dtype=bool)
    per_feature: dict[str, int] = {}
    categories: dict[str, int] = {}
    diffs: list[tuple[int, int, dict[str, Any]]] = []
    for j, name in enumerate(names):
        fv, sv = f_vals[fi, j], spark.values[si, j]
        fn, sn = f_null[fi, j], spark.null[si, j]
        both_val = ~fn & ~sn
        bits_equal = _bits(fv) == _bits(sv)
        bad = ~((fn & sn) | (both_val & bits_equal))
        if not bad.any():
            continue
        row_bad |= bad
        per_feature[name] = int(bad.sum())
        for k in np.flatnonzero(bad)[:MAX_FIRST_DIFFS]:
            fx, sx = float(fv[k]), float(sv[k])
            if fn[k] != sn[k]:
                category = "null_vs_value"
            elif fx == 0.0 and sx == 0.0:
                category = "sign_of_zero"
            elif abs(fx - sx) <= RELATIVE_TOLERANCE * max(abs(fx), abs(sx)):
                category = "within_1e-12"
            else:
                category = "value"
            if (
                category == "value"
                and name.startswith("log10_")
                and f_cents is not None
                and is_d42_candidate(int(f_cents[fi[k]]), fx, sx)
            ):
                category = "d42_candidate"
            diffs.append(
                (
                    int(common[k]),
                    j,
                    {
                        "tx_id": int(common[k]),
                        "feature": name,
                        "flink": _cell(fv[k], bool(fn[k])),
                        "spark": _cell(sv[k], bool(sn[k])),
                        "category": category,
                    },
                )
            )
        # category totals over ALL bad rows of this feature, not only the first few kept as examples
        nulls = bad & (fn != sn)
        value_bad = bad & ~nulls
        zero = value_bad & (fv == 0.0) & (sv == 0.0)
        close = (
            value_bad
            & ~zero
            & (np.abs(fv - sv) <= RELATIVE_TOLERANCE * np.maximum(np.abs(fv), np.abs(sv)))
        )
        far = value_bad & ~zero & ~close
        d42 = 0
        if name.startswith("log10_") and f_cents is not None:
            d42 = sum(
                1
                for k in np.flatnonzero(far)
                if is_d42_candidate(int(f_cents[fi[k]]), float(fv[k]), float(sv[k]))
            )
        for label, n in (
            ("null_vs_value", int(nulls.sum())),
            ("sign_of_zero", int(zero.sum())),
            ("within_1e-12", int(close.sum())),
            ("d42_candidate", d42),
            ("value", int(far.sum()) - d42),
        ):
            if n:
                categories[label] = categories.get(label, 0) + n

    diffs.sort(key=lambda d: (d[0], d[1]))
    rows_compared = int(len(common))
    equal = int((~row_bad).sum())
    duplicate_rows = int(is_copy.sum())
    report = {
        "rows_flink": len(flink),
        "rows_flink_distinct": int(len(f_ids)),
        "rows_spark": len(spark),
        "rows_compared": rows_compared,
        "rows_fully_equal": equal,
        "missing_in_flink": {
            "count": int(len(missing)),
            "examples": missing[:MAX_EXAMPLES].tolist(),
        },
        "extra_in_flink": {"count": int(len(extra)), "examples": extra[:MAX_EXAMPLES].tolist()},
        "duplicate_rows_in_flink": duplicate_rows,
        "duplicate_ids_with_different_values": len(conflicting_ids),
        "per_feature_mismatches": per_feature,
        "categories": categories,
        "d42_candidates": categories.get("d42_candidate", 0),
        "first_diffs": [d[2] for d in diffs[:MAX_FIRST_DIFFS]],
    }
    return _finish(report)


def _finish(report: dict[str, Any]) -> dict[str, Any]:
    compared = report["rows_compared"]
    report["pct_rows_fully_equal"] = (
        report["rows_fully_equal"] / compared * 100 if compared else None
    )
    report["passed"] = bool(
        compared > 0
        and compared == report["rows_spark"]
        and report["rows_fully_equal"] == compared
        and report["missing_in_flink"]["count"] == 0
        and report["extra_in_flink"]["count"] == 0
        and report["duplicate_rows_in_flink"] == 0
    )
    return report


def merge_reports(reports: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Combine the reports of disjoint tx_id ranges (a tx_id and its copies share one range)."""
    out: dict[str, Any] = {
        k: sum(r[k] for r in reports)
        for k in (
            "rows_flink",
            "rows_flink_distinct",
            "rows_spark",
            "rows_compared",
            "rows_fully_equal",
            "duplicate_rows_in_flink",
            "duplicate_ids_with_different_values",
            "d42_candidates",
        )
    }
    for key in ("missing_in_flink", "extra_in_flink"):
        examples = [x for r in reports for x in r[key]["examples"]]
        out[key] = {
            "count": sum(r[key]["count"] for r in reports),
            "examples": examples[:MAX_EXAMPLES],
        }
    for key in ("per_feature_mismatches", "categories"):
        merged: dict[str, int] = {}
        for r in reports:
            for name, n in r[key].items():
                merged[name] = merged.get(name, 0) + n
        out[key] = merged
    diffs = sorted((d for r in reports for d in r["first_diffs"]), key=lambda d: d["tx_id"])
    out["first_diffs"] = diffs[:MAX_FIRST_DIFFS]
    return _finish(out)


# --- decoding what the Flink sink wrote ------------------------------------------------------


def _schema() -> Any:
    import fastavro

    return fastavro.parse_schema(json.loads(FEATURE_VECTOR_SCHEMA.read_text()))


def decode_feature_vector_messages(messages: Iterable[bytes], n_features: int) -> Vectors:
    """Confluent-framed Avro `FeatureVector` messages -> arrays (null where Avro says null)."""
    import fastavro

    schema = _schema()
    ids: list[int] = []
    cents: list[int] = []
    rows: list[list[float | None]] = []
    for msg in messages:
        if len(msg) < 5 or msg[0] != 0:
            raise ValueError("message does not start with the Confluent frame (magic byte 0 + id)")
        rec = fastavro.schemaless_reader(io.BytesIO(msg[5:]), schema)
        if len(rec["values"]) != n_features:
            raise ValueError(
                f"tx {rec['tx_id']}: {len(rec['values'])} values, expected {n_features}"
            )
        ids.append(rec["tx_id"])
        cents.append(rec["amount_paid_usd_cents"])
        rows.append(rec["values"])
    values = np.array([[0.0 if v is None else v for v in r] for r in rows], dtype=np.float64)
    null = np.array([[v is None for v in r] for r in rows], dtype=bool)
    return Vectors(
        tx_id=np.array(ids, dtype=np.int64),
        values=values.reshape(len(ids), n_features),
        null=null.reshape(len(ids), n_features),
        amount_paid_usd_cents=np.array(cents, dtype=np.int64),
    )


# --- readers that need the stack (used by tests/parity/run_parity.py) -------------------------


def consume_vectors(
    topic: str, n_features: int, out_dir: Path, brokers: str, batch: int = 50_000
) -> dict[str, Any]:
    """Read `topic` with `read_committed` to the end of every partition into Parquet part files.

    Returns counts. The batches are written as they are decoded so a 5-million-row run never holds
    the whole topic in memory. Columns: tx_id, amount_paid_usd_cents, f0 .. f<n-1> (nullable).
    """
    import pyarrow as pa
    import pyarrow.parquet as pq
    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

    from stream.settings import CLIENT_CONFIG

    out_dir.mkdir(parents=True, exist_ok=True)
    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            **CLIENT_CONFIG,
            "group.id": f"m04-parity-{topic}-{id(out_dir)}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
            "auto.offset.reset": "earliest",
        }
    )
    parts = sorted(consumer.list_topics(topic, timeout=30).topics[topic].partitions)
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])
    pending, total, files = set(parts), 0, 0
    buffer: list[bytes] = []

    def flush() -> None:
        nonlocal total, files, buffer
        if not buffer:
            return
        v = decode_feature_vector_messages(buffer, n_features)
        cols: dict[str, Any] = {
            "tx_id": pa.array(v.tx_id),
            "amount_paid_usd_cents": pa.array(v.amount_paid_usd_cents),
        }
        for j in range(n_features):
            cols[f"f{j}"] = pa.array(v.values[:, j], mask=v.null[:, j])
        pq.write_table(pa.table(cols), out_dir / f"part-{files:05d}.parquet", compression="zstd")
        total += len(v)
        files += 1
        buffer = []

    try:
        while pending:
            for msg in consumer.consume(5000, 1.0):
                error = msg.error()
                if error is None:
                    buffer.append(msg.value())
                    if len(buffer) >= batch:
                        flush()
                elif error.code() == KafkaError._PARTITION_EOF:
                    pending.discard(msg.partition())
                else:
                    raise RuntimeError(str(error))
        flush()
    finally:
        consumer.close()
    return {"topic": topic, "messages": total, "parquet_files": files, "dir": str(out_dir)}


def _table_to_vectors(table: Any, names: Sequence[str], columns: Sequence[str]) -> Vectors:
    import pyarrow as pa
    import pyarrow.compute as pc

    def col(c: str) -> tuple[np.ndarray, np.ndarray]:
        arr = table.column(c)
        null = pc.is_null(arr).to_numpy(zero_copy_only=False)
        filled = pc.fill_null(arr, pa.scalar(0, arr.type))
        return filled.to_numpy(zero_copy_only=False).astype(np.float64), np.asarray(
            null, dtype=bool
        )

    n = table.num_rows
    values = np.zeros((n, len(names)), dtype=np.float64)
    null = np.zeros((n, len(names)), dtype=bool)
    for j, c in enumerate(columns):
        values[:, j], null[:, j] = col(c)
    cents = (
        table.column("amount_paid_usd_cents").to_numpy(zero_copy_only=False).astype(np.int64)
        if "amount_paid_usd_cents" in table.column_names
        else None
    )
    return Vectors(
        tx_id=table.column("tx_id").to_numpy(zero_copy_only=False).astype(np.int64),
        values=values,
        null=null,
        amount_paid_usd_cents=cents,
    )


def load_flink_parquet(directory: Path, names: Sequence[str], lo: int, hi: int) -> Vectors:
    """The Flink vectors with lo <= tx_id < hi from the Parquet files `consume_vectors` wrote."""
    import pyarrow.dataset as ds

    dataset = ds.dataset(str(directory), format="parquet")
    table = dataset.to_table(filter=(ds.field("tx_id") >= lo) & (ds.field("tx_id") < hi))
    return _table_to_vectors(table, names, [f"f{j}" for j in range(len(names))])


def load_spark_features(dataset: str, names: Sequence[str], lo: int, hi: int) -> Vectors:
    """Spark's `features_tx` rows with lo <= tx_id < hi (a PyIceberg scan)."""
    from pyiceberg.catalog.sql import SqlCatalog

    from batch.spark import common

    catalog = SqlCatalog("lake", uri=common.pyiceberg_uri(), warehouse=f"file://{common.WAREHOUSE}")
    table = catalog.load_table(f"aml_{dataset}.features_tx")
    scan = table.scan(
        row_filter=f"tx_id >= {lo} AND tx_id < {hi}", selected_fields=("tx_id", *names)
    )
    return _table_to_vectors(scan.to_arrow(), names, list(names))


def spark_id_range(dataset: str, frm_ms: int, to_ms: int) -> tuple[int, int, int]:
    """(first tx_id, last tx_id + 1, rows) of the rows with frm_ms <= event_ts_ms < to_ms."""
    from pyiceberg.catalog.sql import SqlCatalog

    from batch.spark import common

    catalog = SqlCatalog("lake", uri=common.pyiceberg_uri(), warehouse=f"file://{common.WAREHOUSE}")
    table = catalog.load_table(f"aml_{dataset}.features_tx")
    ids = (
        table.scan(
            row_filter=f"event_ts_ms >= {frm_ms} AND event_ts_ms < {to_ms}",
            selected_fields=("tx_id",),
        )
        .to_arrow()
        .column("tx_id")
        .to_numpy(zero_copy_only=False)
    )
    if len(ids) == 0:
        raise RuntimeError("no rows of features_tx in that range")
    if int(ids.max()) - int(ids.min()) + 1 != len(ids):
        raise RuntimeError("the tx_ids of the range are not contiguous (D36 says they are)")
    return int(ids.min()), int(ids.max()) + 1, int(len(ids))


def id_chunks(lo: int, hi: int, size: int = 500_000) -> Iterator[tuple[int, int]]:
    for start in range(lo, hi, size):
        yield start, min(start + size, hi)
