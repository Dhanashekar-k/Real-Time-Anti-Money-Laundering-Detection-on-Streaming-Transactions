"""Feature vectors of real lake rows, published as `tx.features` records (M05 tooling).

The scorer and the alert service can be exercised without the Flink job: this reads Spark's
`features_tx` (the values the model was trained on) and the four non-label columns of
`raw_transactions` that a `FeatureVector` carries, and publishes them. Labels and splits are never
selected (CLAUDE.md rule 2): the scan lists its columns.
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RAW_COLUMNS = ("tx_id", "sender_key", "receiver_key", "amount_paid_usd_cents")


def feature_names() -> list[str]:
    return (ROOT / "features" / "feature_names_v1.txt").read_text().split()


def feature_rows(ds: str, lo: int, hi: int, now_ms: int | None = None) -> list[dict[str, Any]]:
    """FeatureVector dicts for lo <= tx_id < hi, in tx_id order (spec_version 1)."""
    from pyiceberg.catalog.sql import SqlCatalog

    from batch.spark import common

    names = feature_names()
    cat = SqlCatalog("lake", uri=common.pyiceberg_uri(), warehouse=f"file://{common.WAREHOUSE}")
    flt = f"tx_id >= {lo} AND tx_id < {hi}"
    feats = (
        cat.load_table(f"aml_{ds}.features_tx")
        .scan(row_filter=flt, selected_fields=("tx_id", "event_ts_ms", "owner_bank_id", *names))
        .to_arrow()
        .sort_by("tx_id")
        .to_pylist()
    )
    raw = {
        r["tx_id"]: r
        for r in cat.load_table(f"aml_{ds}.raw_transactions")
        .scan(row_filter=flt, selected_fields=RAW_COLUMNS)
        .to_arrow()
        .to_pylist()
    }
    now = now_ms if now_ms is not None else int(time.time() * 1000)
    out = []
    for f in feats:
        r = raw[f["tx_id"]]
        out.append(
            {
                "tx_id": f["tx_id"],
                "bank_id": f["owner_bank_id"],
                "event_ts_ms": f["event_ts_ms"],
                "sender_key": r["sender_key"],
                "receiver_key": r["receiver_key"],
                "amount_paid_usd_cents": r["amount_paid_usd_cents"],
                "spec_version": 1,
                "values": [None if f[n] is None else float(f[n]) for n in names],
                "replay_emit_ts_ms": now,
                "connector_ts_ms": now,
                "features_ts_ms": now,
            }
        )
    return out


def publish(rows: Iterable[dict[str, Any]], prefix: str, brokers: str, registry_url: str) -> int:
    """Produce `rows` to `<prefix>tx.features` (Confluent Avro, key = tx_id). Returns the count."""
    import json

    from confluent_kafka import Producer

    from services.common import avro_wire
    from stream.settings import CLIENT_CONFIG, PRODUCER_CONFIG

    schema = json.loads((ROOT / "contracts" / "feature_vector.avsc").read_text())
    enc = avro_wire.Encoder(
        avro_wire.ConfluentRegistry(registry_url), f"{prefix}tx.features-value", schema
    )
    p = Producer({"bootstrap.servers": brokers, **CLIENT_CONFIG, **PRODUCER_CONFIG})
    n = 0
    for r in rows:
        p.produce(f"{prefix}tx.features", key=str(r["tx_id"]).encode(), value=enc.encode(r))
        n += 1
        if n % 20000 == 0:
            p.poll(0)
    if p.flush(120):
        raise RuntimeError("not every feature vector was delivered")
    return n
