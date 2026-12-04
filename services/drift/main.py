"""The drift monitor: consumer group `drift` on `tx.features` and `tx.scores` (M08 v2).

    uv run python -m services.drift.main [--topic-prefix P] [--dbname scratch] [--idle-exit 60]

It bins every value with the edges of the SERVING model version's `baseline_dist.json`. At each
event-time day boundary it writes `results/M08/drift/<day>.json` and sets the gauges
`feature_psi{bank,feature}`, `score_psi{bank}`, `alerts_per_day{bank}` (plus
`alerts_per_1k_tx{bank}`, their baselines and `drift_alert{bank}`). A drift alert (score PSI > 0.25
or >= 3 retained features > 0.25; only for a bank-day with >= 10,000 records; the alert rate per
1,000 transactions is exported and written but is not a rule, D86 update 2) adds an `audit_log` row
(`system:drift`, `drift_alert`, once per bank and day) and sets `drift_alert{bank}` to 1. It NEVER
retrains: retraining needs labels, labels arrive late, and promotion has a gate (D85).

It does not commit offsets: a day's counts live in memory, so a restart re-reads the topics from the
start and recomputes every day (each day file is a pure function of the topics; the topics must
still hold the run). It reads `read_committed`. No label, split or pattern field is read.
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from pathlib import Path
from typing import Any

import yaml

from services.common import avro_wire, db, settings, thresholds
from services.drift import core, monitor

ROOT = Path(__file__).resolve().parents[2]
FEATURE_SCHEMA = json.loads((ROOT / "contracts" / "feature_vector.avsc").read_text())
SCORE_SCHEMA = json.loads((ROOT / "contracts" / "score.avsc").read_text())


def load_baseline(ds: str, path: Path | None = None) -> core.Baseline:
    path = path or ROOT / "results" / "M02" / ds / "baseline_dist.json"
    doc = json.loads(path.read_text())
    names = (ROOT / "features" / f"feature_names_v{doc['spec_version']}.txt").read_text().split()
    return core.Baseline.from_json(doc, source=str(path.relative_to(ROOT)), names=names)


def _active_modes(ds: str, active: dict[str, float]) -> dict[str, str]:
    """bank -> the threshold mode (`f1_optimal`, `budget`) whose threshold is the serving one."""
    doc = yaml.safe_load((ROOT / "config" / f"thresholds_{ds}.yaml").read_text())
    modes = {}
    for bank, blocks in doc["banks"].items():
        for mode, block in blocks.items():
            ok = isinstance(block, dict) and "threshold" in block and bank in active
            if ok and abs(block["threshold"] - active[bank]) < 1e-9:
                modes[bank] = mode
    return modes


def alerts_baseline_from_thresholds(
    baseline: core.Baseline, ds: str, active: dict[str, float]
) -> None:
    """Alerts per day (reported, gauge only) from the thresholds actually serving.

    `baseline_dist.json` holds the BUDGET mode's alerts per day (200); the live thresholds may be
    the F1-optimal ones (about 117 a day on validation for bank A). With no match the baseline's own
    stays and the file says so.
    """
    doc = yaml.safe_load((ROOT / "config" / f"thresholds_{ds}.yaml").read_text())
    used = []
    for bank, mode in _active_modes(ds, active).items():
        block = doc["banks"][bank][mode]
        per_day = block.get("val_alerts_per_day", block.get("alerts_per_day"))
        if per_day is not None:
            baseline.alerts_per_day[bank] = float(per_day)
            used.append(f"{bank}:{mode}")
    if used:
        baseline.alerts_source = f"config/thresholds_{ds}.yaml, validation alerts per day of {used}"


def _rel(path: Path) -> str:
    try:
        return str(path.relative_to(ROOT))
    except ValueError:
        return str(path)


def alert_rate_from_baseline_file(
    baseline: core.Baseline, ds: str, active: dict[str, float], path: Path | None = None
) -> None:
    """Rule 3's baseline: alerts per 1,000 transactions on validation, for the SERVING mode.

    The file is written by `ops/drift_alert_baseline.py`. A bank whose active threshold matches no
    mode, or a missing file, leaves the rate rule OFF for that bank and `alert_rate_source` says so
    (no silent fallback to another mode).
    """
    path = path or ROOT / "results" / "M08" / ds / "drift_alert_rate_baseline.json"
    if not path.is_file():
        baseline.alert_rate_source = f"none: {_rel(path)} is missing, the rule is off"
        return
    doc = json.loads(path.read_text())
    if str(doc["model_version"]) != baseline.model_version:
        baseline.alert_rate_source = "none: the rate file is for another model version, rule off"
        return
    used = []
    for bank, mode in _active_modes(ds, active).items():
        entry = doc["banks"].get(bank, {}).get(mode)
        if entry:
            baseline.alert_rate_per_1k[bank] = float(entry["alerts_per_1k"])
            used.append(f"{bank}:{mode}")
    baseline.alert_rate_source = (
        f"{_rel(path)}, validation alerts per 1,000 rows of {used}"
        if used
        else "none: the serving thresholds match no mode of the rate file, the rule is off"
    )


def load_exclusions(path: Path | None = None) -> dict[str, str]:
    """Features left out of the rules: `day_of_week` (built in) and drift_rule_exclusions.yaml."""
    path = path or ROOT / "config" / "drift_rule_exclusions.yaml"
    excluded = dict(core.EXCLUDED_FEATURES)
    if path.is_file():
        excluded.update(yaml.safe_load(path.read_text())["excluded"])
    return excluded


def names_by_spec() -> dict[int, list[str]]:
    class Names(dict):
        def __missing__(self, spec: int) -> list[str]:
            self[spec] = (ROOT / "features" / f"feature_names_v{spec}.txt").read_text().split()
            return self[spec]

    return Names()


def audit_drift(pool: Any, day: str, bank: str, reasons: list[str], report: dict[str, Any]) -> bool:
    """One `audit_log` row per (bank, day): True if it was inserted, False if already there."""
    payload = {
        "day": day,
        "reasons": reasons,
        "score_psi": report.get("score_psi"),
        "features_over_act": report.get("features_over_act"),
        "alerts": report.get("alerts"),
        "alerts_per_1k": report.get("alerts_per_1k"),
        "alerts_per_1k_baseline": report.get("alerts_per_1k_baseline"),
        "no_automatic_retrain": True,
    }
    with pool.connection() as conn, conn.transaction():
        cur = conn.execute(
            "INSERT INTO audit_log (actor, action, payload, bank_id) "
            "SELECT 'system:drift', 'drift_alert', %s::jsonb, %s WHERE NOT EXISTS ("
            "  SELECT 1 FROM audit_log WHERE action = 'drift_alert' AND bank_id = %s"
            "  AND payload->>'day' = %s)",
            (json.dumps(payload), bank, bank, day),
        )
        return cur.rowcount == 1


def partition_counts(consumer: Any, decoders: Any) -> dict[str, int]:
    """Partitions per topic, keyed `features` / `scores`: a watermark needs every one of them."""
    out: dict[str, int] = {}
    for topic in decoders:
        meta = consumer.list_topics(topic, timeout=15).topics[topic]
        out["features" if topic.endswith("tx.features") else "scores"] = len(meta.partitions)
    return out


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--topic-prefix", default="")
    p.add_argument("--group", default="drift")
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--baseline", type=Path)
    p.add_argument("--out-dir", type=Path, default=ROOT / "results" / "M08" / "drift")
    p.add_argument("--dbname", default=None, help="scratch database (runs and tests)")
    p.add_argument(
        "--min-rows", type=int, default=core.MIN_RECORDS, help="records per bank-day to be judged"
    )
    p.add_argument("--grace-min", type=float, default=10.0, help="event minutes after midnight")
    p.add_argument("--metrics-port", type=int, default=0)
    p.add_argument("--idle-exit", type=float, default=0.0, help="seconds quiet before exiting")
    return p


def main(argv: list[str] | None = None) -> int:
    from confluent_kafka import Consumer
    from prometheus_client import Counter, Gauge, start_http_server

    from batch.spark import common
    from stream.settings import BROKERS, CLIENT_CONFIG, SCHEMA_REGISTRY

    args = build_parser().parse_args(argv)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    finished = {"input": False}  # SIGUSR1: the topics are final and were read to the end
    signal.signal(signal.SIGUSR1, lambda *_: finished.update(input=True))
    g_feat = Gauge("feature_psi", "PSI of a feature, last closed day", ["bank", "feature"])
    g_score = Gauge("score_psi", "PSI of the score, last closed day", ["bank"])
    g_alerts = Gauge(
        "alerts_per_day", "scores at or above the threshold, last closed day", ["bank"]
    )
    g_base = Gauge("alerts_per_day_baseline", "expected alerts per day", ["bank"])
    g_rate = Gauge("alerts_per_1k_tx", "alerts per 1,000 scored transactions, last day", ["bank"])
    g_rate_base = Gauge("alerts_per_1k_tx_baseline", "expected alerts per 1,000 tx", ["bank"])
    g_alert = Gauge("drift_alert", "1 if a drift rule fired on the last closed day", ["bank"])
    g_day = Gauge("drift_last_day_end_ms", "end (UTC ms) of the last closed day")
    c_in = Counter("records_in_total", "records consumed", ["topic"])
    c_days = Counter("drift_days_closed_total", "event-time days closed")
    if args.metrics_port:
        start_http_server(args.metrics_port, addr=settings.METRICS_ADDR)

    baseline = load_baseline(args.ds, args.baseline)
    pool = db.service_pool(dbname=args.dbname)
    provider = thresholds.ThresholdProvider(pool)
    active = {b: t.value for b, t in provider.get().items()}
    alerts_baseline_from_thresholds(baseline, args.ds, active)
    alert_rate_from_baseline_file(baseline, args.ds, active)
    registry = avro_wire.ConfluentRegistry(SCHEMA_REGISTRY)
    decoders = {
        f"{args.topic_prefix}tx.features": avro_wire.Decoder(registry, FEATURE_SCHEMA),
        f"{args.topic_prefix}tx.scores": avro_wire.Decoder(registry, SCORE_SCHEMA),
    }
    consumer = Consumer(
        {
            "bootstrap.servers": BROKERS,
            **CLIENT_CONFIG,
            "group.id": f"{args.topic_prefix}{args.group}",
            "enable.auto.commit": False,  # never committed: see the module docstring
            "isolation.level": "read_committed",
            "auto.offset.reset": "earliest",
            "enable.partition.eof": False,
        }
    )
    mon = monitor.Monitor(
        baseline,
        lambda: {b: t.value for b, t in provider.get().items()},
        names_by_spec(),
        args.out_dir,
        min_rows=args.min_rows,
        grace_ms=int(args.grace_min * 60_000),
        partitions=partition_counts(consumer, decoders),
        excluded=load_exclusions(),
        meta={"ds": args.ds, "topic_prefix": args.topic_prefix, **common.provenance()},
    )
    consumer.subscribe(list(decoders))

    def publish(doc: dict[str, Any]) -> None:
        c_days.inc()
        g_day.set(core.day_end_ms(doc["day"]))
        for bank, rep in doc["banks"].items():
            g_alert.labels(bank=bank).set(1 if rep["alert_reasons"] else 0)
            if rep["alerts"] is not None:
                g_alerts.labels(bank=bank).set(rep["alerts"])
            if rep["alerts_baseline_per_day"] is not None:
                g_base.labels(bank=bank).set(rep["alerts_baseline_per_day"])
            if rep["judged"]:  # a thin day sets none of the judged gauges: Grafana judges them too
                if rep["alerts_per_1k"] is not None:
                    g_rate.labels(bank=bank).set(rep["alerts_per_1k"])
                if rep["alerts_per_1k_baseline"] is not None:
                    g_rate_base.labels(bank=bank).set(rep["alerts_per_1k_baseline"])
                g_score.labels(bank=bank).set(rep["score_psi"])
                for name, v in rep["feature_psi"].items():
                    g_feat.labels(bank=bank, feature=name).set(v)
            if rep["alert_reasons"]:
                audit_drift(pool, doc["day"], bank, rep["alert_reasons"], rep)
        print(
            json.dumps({"event": "day_closed", "day": doc["day"], "complete": doc["complete"],
                        "alert": doc["drift_alert"]["fired"]}), flush=True,
        )  # fmt: skip

    last_data = time.monotonic()
    try:
        while True:
            msgs = [m for m in consumer.consume(2000, 0.5) if m.error() is None]
            if not msgs:
                if finished["input"]:
                    break
                if args.idle_exit and time.monotonic() - last_data >= args.idle_exit:
                    break
                continue
            last_data = time.monotonic()
            feats, scores, f_parts, s_parts = [], [], [], []
            for m in msgs:
                row = decoders[m.topic()].decode(m.value())
                if m.topic().endswith("tx.features"):
                    feats.append(row)
                    f_parts.append(m.partition())
                else:
                    scores.append(row)
                    s_parts.append(m.partition())
                c_in.labels(topic=m.topic()).inc()
            if feats:
                mon.add_features(feats, f_parts)
            if scores:
                mon.add_scores(scores, s_parts)
            for doc in mon.close_ready():
                publish(doc)
    finally:
        consumer.close()
        for doc in mon.end_of_input() if finished["input"] else mon.flush_all():
            publish(doc)
        pool.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
