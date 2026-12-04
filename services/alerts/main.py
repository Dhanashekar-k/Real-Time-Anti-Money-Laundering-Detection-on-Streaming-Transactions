"""The alert service: `tx.scores` -> Postgres `alerts`, `cases`, `case_jobs`, `audit_log` (M05).

    uv run python -m services.alerts.main [--topic-prefix P] [--dbname scratch] [--idle-exit 30]

Group `alerts`, `read_committed`, no auto-commit. Connects as `aml_service`, never `postgres`.
Thresholds come from `bank_thresholds`, refreshed every 30 s. One transaction per Kafka batch; the
offsets are committed after it (`loop.run_once`).
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from pathlib import Path

from services.alerts import loop
from services.common import avro_wire, db, settings, thresholds

ROOT = Path(__file__).resolve().parents[2]
SCORE_SCHEMA = json.loads((ROOT / "contracts" / "score.avsc").read_text())


class SpecNames(dict):
    """Feature names per spec version, read from `features/feature_names_v<n>.txt` on first use."""

    def __missing__(self, spec_version: int) -> list[str]:
        path = ROOT / "features" / f"feature_names_v{spec_version}.txt"
        self[spec_version] = path.read_text().split()  # FileNotFoundError: no such spec, loudly
        return self[spec_version]


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--topic-prefix", default="")
    p.add_argument("--group", default="alerts")
    p.add_argument("--dbname", default=None, help="scratch database (runs and tests)")
    p.add_argument("--metrics-port", type=int, default=0)
    p.add_argument("--idle-exit", type=float, default=0.0, help="seconds quiet before exiting")
    p.add_argument(
        "--allow-threshold-model-mismatch",
        action="store_true",
        help="alert on scores of a model other than the one the threshold was tuned for (demos)",
    )
    p.add_argument("--summary", type=Path)
    return p


def main(argv: list[str] | None = None) -> int:
    from confluent_kafka import Consumer
    from prometheus_client import Counter, Histogram, start_http_server

    from stream.settings import BROKERS, CLIENT_CONFIG, SCHEMA_REGISTRY

    args = build_parser().parse_args(argv)
    # SIGTERM must run the `finally` below (summary, consumer close), not just kill the process
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    created = Counter("alerts_created_total", "alerts inserted")
    by_bank = Counter("alerts_by_bank_total", "alerts inserted, per bank", ["bank"])
    recs_in = Counter("records_in_total", "tx.scores records consumed and processed")
    errors = Counter("errors_total", "errors that stopped a batch, by exception class", ["code"])
    batch_s = Histogram("batch_seconds", "seconds per batch: the DB transaction and its COMMIT")
    dups = Counter("duplicates_suppressed_total", "deliveries absorbed by the unique key")
    lat = Histogram(
        "alert_latency_ms",
        "replay emit to alert, ms",
        buckets=(50, 100, 250, 500, 1000, 2000, 5000, 10000, 30000, 60000, 300000),
    )
    if args.metrics_port:
        start_http_server(args.metrics_port, addr=settings.METRICS_ADDR)

    decoder = avro_wire.Decoder(avro_wire.ConfluentRegistry(SCHEMA_REGISTRY), SCORE_SCHEMA)
    pool = db.service_pool(dbname=args.dbname)
    provider = thresholds.ThresholdProvider(pool)
    state = loop.ServiceState(
        provider.get(), SpecNames(), allow_model_mismatch=args.allow_threshold_model_mismatch
    )
    consumer = Consumer(
        {
            "bootstrap.servers": BROKERS,
            **CLIENT_CONFIG,
            "group.id": f"{args.topic_prefix}{args.group}",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "auto.offset.reset": "earliest",
            "enable.partition.eof": False,
        }
    )
    consumer.subscribe([f"{args.topic_prefix}tx.scores"])
    total = loop.core.BatchResult()
    db_secs: list[float] = []
    last_data = time.monotonic()
    try:
        while True:
            state.thresholds = provider.get()  # at most one DB read per 30 s
            try:
                res = loop.run_once(consumer, pool, state, decode=decoder.decode)
            except Exception as exc:
                errors.labels(code=type(exc).__name__).inc()  # then the process stops
                raise
            if res is None:
                if args.idle_exit and time.monotonic() - last_data >= args.idle_exit:
                    break
                continue
            last_data = time.monotonic()
            created.inc(res.alerts_created)
            recs_in.inc(res.records_in)
            batch_s.observe(res.db_seconds)
            for bank, n in res.alerts_by_bank.items():
                by_bank.labels(bank=bank).inc(n)
            dups.inc(res.duplicates_suppressed)
            for v in res.latencies_ms:
                lat.observe(v)
            total.add(res)
            db_secs.append(res.db_seconds)
    finally:
        consumer.close()
        pool.close()
        if args.summary:
            doc = {
                k: getattr(total, k)
                for k in total.__dataclass_fields__
                if k not in ("latencies_ms", "db_seconds")
            }
            ordered = sorted(db_secs)
            doc["db_batches"] = len(ordered)
            doc["db_seconds_per_batch"] = {
                "mean": sum(ordered) / len(ordered) if ordered else None,
                "p99": ordered[int(0.99 * (len(ordered) - 1))] if ordered else None,
                "max": ordered[-1] if ordered else None,
                "includes": "the transaction's statements and its COMMIT",
            }
            doc["threshold_refresh_errors"] = provider.refresh_errors
            args.summary.write_text(json.dumps(doc, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
