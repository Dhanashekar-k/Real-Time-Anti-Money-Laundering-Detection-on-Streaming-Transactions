"""The scorer service: `tx.features` -> `tx.scores` (M05 step 1).

    uv run python -m services.scorer.main [--topic-prefix P] [--alias champion] [--idle-exit 30]

Group `scorer`, `read_committed`, no auto-commit. The model is `aml-xgb` resolved through the alias
(`ml.registry.SCORER_ALIAS` unless `--alias`), pinned by version, refused unless the host-side
provenance gate attested that version (`--attestation`). `spec_version` comes from the model run's
param (the registry has no spec tag). Every score carries its model version; the swap happens
between batches only. Metrics on `--metrics-port`.
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from pathlib import Path
from typing import Any

from services.common import avro_wire, db, provenance, settings, thresholds
from services.scorer import core, service

ROOT = Path(__file__).resolve().parents[2]
SCORE_SCHEMA = json.loads((ROOT / "contracts" / "score.avsc").read_text())
FEATURE_SCHEMA = json.loads((ROOT / "contracts" / "feature_vector.avsc").read_text())


def mlflow_registry(
    alias: str,
    tracking_uri: str,
    feature_names_for,
    verify=None,
    pin_version: str | None = None,
    inference_threads: int | None = None,
):
    """`resolve` and `load` callables over MLflow for `ModelWatcher`.

    `pin_version` fixes the served version by NUMBER: `resolve` then ignores the alias, so a
    `champion` move cannot swap the model (the M08 chaos runs: a swap would show as `extra` and
    `score_mismatches`). `inference_threads` pins the booster to that many prediction threads (the
    chaos runs use 1: exact score comparison); None leaves XGBoost's default."""
    import mlflow
    import mlflow.xgboost

    from ml import registry

    mlflow.set_tracking_uri(tracking_uri)
    client = mlflow.MlflowClient()

    def resolve() -> str:
        if pin_version is not None:
            return pin_version
        return str(client.get_model_version_by_alias(registry.MODEL_NAME, alias).version)

    def load(version: str) -> core.ModelBundle:
        mv = client.get_model_version(registry.MODEL_NAME, version)
        if verify is not None:
            verify(version, mv.run_id)  # the attestation names the run, not just the number
        spec = int(client.get_run(mv.run_id).data.params["spec_version"])
        booster = mlflow.xgboost.load_model(f"models:/{registry.MODEL_NAME}/{version}")
        names = list(booster.feature_names)
        if names != feature_names_for(spec):
            raise RuntimeError(f"model v{version}: feature names differ from spec v{spec}")
        best = int(booster.best_iteration)  # AttributeError if the model has none: refused
        if inference_threads is not None:
            core.pin_inference_threads(booster, inference_threads)
        return core.ModelBundle(booster, registry.MODEL_NAME, version, spec, names, best)

    return resolve, load


def feature_names_for(spec_version: int) -> list[str]:
    return (ROOT / "features" / f"feature_names_v{spec_version}.txt").read_text().split()


class KafkaProducer:
    """Delivers scores (Confluent Avro) and DLQ records (JSON); `flush` counts failed ones."""

    def __init__(self, brokers: str, prefix: str, encoder: avro_wire.Encoder) -> None:
        from confluent_kafka import Producer

        from stream.settings import CLIENT_CONFIG, PRODUCER_CONFIG

        self._p = Producer({"bootstrap.servers": brokers, **CLIENT_CONFIG, **PRODUCER_CONFIG})
        self._enc, self._scores, self._dlq = encoder, f"{prefix}tx.scores", f"{prefix}tx.dlq"
        self._failed = 0

    def _cb(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self._failed += 1

    def produce_score(self, s: dict[str, Any]) -> None:
        self._p.produce(
            self._scores,
            key=str(s["tx_id"]).encode(),
            value=self._enc.encode(s),
            on_delivery=self._cb,
        )

    def produce_dlq(self, rec: dict[str, Any]) -> None:
        self._p.produce(self._dlq, value=json.dumps(rec).encode(), on_delivery=self._cb)

    def flush(self) -> int:
        self._p.flush(120)
        failed, self._failed = self._failed, 0
        return failed + self._p.flush(0)  # anything still queued after 120 s counts as failed


def build_parser() -> argparse.ArgumentParser:
    from ml import registry

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--topic-prefix", default="")
    p.add_argument("--group", default="scorer")
    p.add_argument("--alias", default=registry.SCORER_ALIAS)
    p.add_argument(
        "--model-version",
        default=None,
        help="serve exactly this registry version and never follow the alias (hot swap off)",
    )
    p.add_argument(
        "--attestation",
        type=Path,
        default=ROOT / "results" / "M05" / "hi_small" / "attestation.json",
    )
    p.add_argument(
        "--allow-unattested",
        default="",
        help="comma-separated versions loaded WITHOUT the provenance gate (demos); recorded",
    )
    p.add_argument("--dbname", default=None, help="scratch database (runs and tests)")
    p.add_argument("--metrics-port", type=int, default=0)
    p.add_argument("--poll-model-s", type=float, default=60.0)
    p.add_argument("--idle-exit", type=float, default=0.0, help="seconds quiet before exiting")
    p.add_argument(
        "--inference-threads",
        type=int,
        default=None,
        help="predict with this many threads (the chaos runs: 1, exact score comparison)",
    )
    p.add_argument("--summary", type=Path)
    return p


def main(argv: list[str] | None = None) -> int:
    from confluent_kafka import Consumer
    from prometheus_client import Counter, Gauge, Histogram, start_http_server

    from stream.settings import BROKERS, CLIENT_CONFIG, SCHEMA_REGISTRY

    args = build_parser().parse_args(argv)
    # SIGTERM must run the `finally` below (summary, consumer close), not just kill the process
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    rows = Counter("rows_scored_total", "scores produced")
    cands = Counter("candidates_total", "scores at or above the lowest bank threshold")
    mism = Counter("spec_mismatch_total", "rows sent to the DLQ as SPEC_MISMATCH")
    batch_s = Histogram("batch_seconds", "seconds per batch")
    recs_in = Counter("records_in_total", "tx.features records consumed")
    recs_out = Counter("records_out_total", "tx.scores records produced")
    dlq = Counter("dlq_total", "records sent to tx.dlq", ["error_code"])
    errors = Counter("errors_total", "errors that stopped a batch, by exception class", ["code"])
    e2e = Histogram(
        "e2e_latency_ms",
        "replay emit to scored, ms",
        buckets=(50, 100, 250, 500, 1000, 2000, 5000, 10000, 30000, 60000, 300000),
    )
    gauge = Gauge("model_version", "the loaded model version (numeric)")
    if args.metrics_port:
        start_http_server(args.metrics_port, addr=settings.METRICS_ADDR)

    registry_client = avro_wire.ConfluentRegistry(SCHEMA_REGISTRY)
    decoder = avro_wire.Decoder(registry_client, FEATURE_SCHEMA)
    encoder = avro_wire.Encoder(
        registry_client, f"{args.topic_prefix}tx.scores-value", SCORE_SCHEMA
    )
    pool = db.service_pool(dbname=args.dbname)
    provider = thresholds.ThresholdProvider(pool)
    unattested = {v for v in args.allow_unattested.split(",") if v}

    def verify(version: str, run_id: str) -> None:
        if version not in unattested:
            provenance.check_run(args.attestation, version, run_id)

    resolve, load = mlflow_registry(
        args.alias, settings.MLFLOW_URI, feature_names_for, verify,
        pin_version=args.model_version, inference_threads=args.inference_threads,
    )  # fmt: skip
    watcher = service.ModelWatcher(
        resolve,
        load,
        lambda: provenance.attested_versions(args.attestation) | unattested,
        poll_s=args.poll_model_s,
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
    consumer.subscribe([f"{args.topic_prefix}tx.features"])
    producer = KafkaProducer(BROKERS, args.topic_prefix, encoder)

    total = {"scored": 0, "candidates": 0, "spec_mismatch": 0, "versions": {}}
    last_data = time.monotonic()
    try:
        while True:
            t0 = time.perf_counter()
            try:
                stats = service.run_once(
                    consumer,
                    producer,
                    watcher,
                    provider.get,
                    decode=lambda m: decoder.decode(m.value()),
                )
            except Exception as exc:
                errors.labels(code=type(exc).__name__).inc()  # then the process stops
                raise
            if stats is None:
                if args.idle_exit and time.monotonic() - last_data >= args.idle_exit:
                    break
                continue
            last_data = time.monotonic()
            batch_s.observe(time.perf_counter() - t0)
            rows.inc(stats.scored)
            recs_in.inc(stats.records_in)
            recs_out.inc(stats.scored)
            if stats.spec_mismatch:
                dlq.labels(error_code="SPEC_MISMATCH").inc(stats.spec_mismatch)
            for v in stats.latencies_ms:
                e2e.observe(v)
            cands.inc(stats.candidates)
            mism.inc(stats.spec_mismatch)
            gauge.set(float(stats.model_version))
            total["scored"] += stats.scored
            total["candidates"] += stats.candidates
            total["spec_mismatch"] += stats.spec_mismatch
            total["versions"][stats.model_version] = (
                total["versions"].get(stats.model_version, 0) + stats.scored
            )
    finally:
        consumer.close()
        pool.close()
        if args.summary:
            total.update(
                swaps=watcher.swaps,
                swaps_refused=watcher.swaps_refused,
                swap_errors=watcher.swap_errors,
                versions_loaded_without_the_provenance_gate=sorted(unattested),
            )
            args.summary.write_text(json.dumps(total, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
