"""The local reference of the three-bank kind rehearsal.

It writes `results/M14/<ds>/local_reference_owners3.json`.

    uv run python -m eval.m14_local_reference --ds hi_small [--messages 120000]

The kind rehearsal of M09 compared its counts with `results/M05/hi_small/idempotency.json`, a
two-bank local run. With three banks (`--owners 3`, D87 b) that record does not apply, so this
makes the same kind of record: the first `--messages` messages of 2022-09-05 at 3,000 msg/s, banks
A, B and C, replayed ONCE through the connectors, the Flink job (EOS, 5 s), the scorer and the alert
service into scratch topics and a scratch database (`eval.m05_run.Session`), with the owners-3
budget thresholds (`results/M10/hi_small/thresholds_owners3.json`, version `m10-owners3`, the same
file the cluster's seed CSV is made from). It records the counts the cluster is compared with:
`tx.canonical`, `tx.features`, `tx.scores`, and the alerts, cases, case_jobs and audit_log rows.
Nothing is estimated; every number is read from the topics and the database.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

DAY = ("2022-09-05", "2022-09-06")
RATE = 3000
THRESHOLDS = "results/M10/hi_small/thresholds_owners3.json"
VERSION = "m10-owners3"


def run(ds: str, messages: int, version: str, work: Path) -> dict[str, Any]:
    from eval import m05_run
    from ops import realtime
    from stream.settings import BROKERS

    cell = m05_run.Cell(
        mode="eos", ckpt="5s", rate=RATE, messages=messages, owners=3,
        thresholds=THRESHOLDS, thresholds_mode="budget", thresholds_version=VERSION,
    )  # fmt: skip
    out: dict[str, Any] = {
        "slice": f"the first {messages} messages of {DAY[0]}, banks A, B and C (--owners 3)",
        "pacing": f"rate:{RATE}",
        "thresholds": {"file": THRESHOLDS, "mode": "budget", "version": VERSION},
    }
    with m05_run.Session(cell, work / "a", version).open() as sess:
        out["replay_1"] = sess.replay(*DAY, f"rate:{RATE}", messages, "r1")
        drain = sess.drain()
        drain["features"] = realtime.high_watermark_total(f"{sess.prefix}tx.features", BROKERS)
        out["drain_1"] = drain
        out["after_1"] = {**sess.counts(), **sess.flink_state()["counters"]}
        try:  # a probe: a failure here is recorded, it does not lose the counts above
            out["per_bank_canonical_partitions"] = _per_bank(sess.prefix)
        except Exception as exc:  # noqa: BLE001
            out["per_bank_canonical_partitions"] = {"error": f"{type(exc).__name__}: {exc}"[:200]}
        out["flink"] = sess.flink_state()
    out["vacuous"] = out["after_1"]["alerts"] == 0
    out["passed"] = bool(drain["drained"]) and not out["vacuous"]
    return out


def _per_bank(prefix: str) -> dict[str, int]:
    """Records on `tx.canonical` in each bank's partition range (D57), from the offsets."""
    from confluent_kafka import Consumer, TopicPartition

    from stream import banks
    from stream.settings import BROKERS, CLIENT_CONFIG

    consumer = Consumer(
        {
            "bootstrap.servers": BROKERS,
            **CLIENT_CONFIG,
            "group.id": f"{prefix}ref-probe",
            "enable.auto.commit": False,
        }
    )
    try:
        topic = f"{prefix}tx.canonical"
        counts = {}
        for bank in banks.load().banks.values():
            total = 0
            for part in range(bank.canonical_first or 0, bank.canonical_end):
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, part), timeout=30)
                total += high - low
            counts[bank.bank_id] = total
        return counts
    finally:
        consumer.close()


def main(argv: list[str] | None = None) -> int:
    import mlflow

    from batch.spark import common
    from ml import registry
    from ops import flink_job
    from services.common import settings

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--messages", type=int, default=120_000)
    p.add_argument("--allow-dirty", action="store_true")
    p.add_argument("--out", type=Path)
    args = p.parse_args(argv)
    common.require_data_root()
    if common.git_dirty() and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    if flink_job.feature_jobs(states=flink_job.LIVE_STATES):
        p.error("a feature job is live on the cluster: make flink-stop")
    mlflow.set_tracking_uri(settings.MLFLOW_URI)
    version = registry.resolve_version(mlflow.MlflowClient(), args.ds)
    out = args.out or common.ROOT / "results" / "M14" / args.ds / "local_reference_owners3.json"
    doc: dict[str, Any] = {"dataset": args.ds, "model_version": version}
    try:
        doc["pipeline"] = run(
            args.ds, args.messages, version, common.ROOT / "var" / "m14_local_ref"
        )
    except Exception as exc:  # noqa: BLE001 - recorded
        doc["pipeline"] = {"passed": False, "error": f"{type(exc).__name__}: {exc}"[:500]}
    doc["passed"] = doc["pipeline"].get("passed", False)
    doc.update(common.provenance())
    common.write_json(out, doc)
    print(f"wrote {out}: passed={doc['passed']}")
    return 0 if doc["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
