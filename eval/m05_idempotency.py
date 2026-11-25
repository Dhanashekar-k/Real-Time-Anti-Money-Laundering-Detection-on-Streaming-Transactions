"""M05 idempotency evidence -> results/M05/<ds>/idempotency.json (D09: produced AND suppressed).

    uv run python -m eval.m05_idempotency --ds hi_small [--messages 120000] [--rows 30000]

Two layers, each in its own scratch topics and database:

A. THE PIPELINE. The same deterministic slice (`--max-messages`) of the replay is replayed TWICE
   through connectors, the Flink job (EOS, 5 s), the scorer and the alert service. Flink's
   deduplication (D15) must absorb the second pass: the counter `duplicates_dropped` rises by the
   slice size and the alerts, cases, jobs and audit rows do not change. The slice is the first
   messages of 2022-09-05 (the opening of the data is a burst that an unbounded job flushes nothing
   of, D59), cold, so its alert count is small and not realistic; it is reported, and a
   run with 0 alerts is flagged vacuous.
B. THE ALERT SERVICE. Real feature vectors of validation rows (honest scores) are published TWICE
   to `tx.features`, so every tx_id is scored twice and arrives at the alert service twice; then a
   fresh consumer group re-reads all scores. Duplicates produced (scores minus distinct tx_ids)
   and duplicates suppressed (`duplicates_suppressed_total`) are both reported, and the tables do
   not grow.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

FIRST_TX = 3_100_000  # validation split (D17)
DAY = ("2022-09-05", "2022-09-06")  # a day well inside the data, not the opening burst
RATE = 3000


def layer_a(ds: str, messages: int, version: str, work: Path) -> dict[str, Any]:
    from eval import m05_run

    cell = m05_run.Cell(mode="eos", ckpt="5s", rate=RATE, messages=messages)
    out: dict[str, Any] = {
        "slice_messages": messages,
        "pacing": f"rate:{RATE}",
        "slice": f"the first {messages} messages of {DAY[0]}",
        "why_not_the_start_of_the_data": (
            "the first 30,000 rows span exactly 2.0 event-minutes (a burst), no more than the "
            "2-minute out-of-orderness bound, so an unbounded job holds ALL their legs behind the "
            "watermark: no features, no scores, a vacuous run (measured, D59)"
        ),
    }
    with m05_run.Session(cell, work / "a", version).open() as sess:
        out["replay_1"] = sess.replay(*DAY, f"rate:{RATE}", messages, "r1")
        out["drain_1"] = sess.drain()
        out["after_1"] = {**sess.counts(), **sess.flink_state()["counters"]}
        out["replay_2"] = sess.replay(*DAY, f"rate:{RATE}", messages, "r2")
        out["drain_2"] = sess.drain()
        out["after_2"] = {**sess.counts(), **sess.flink_state()["counters"]}
        out["flink"] = sess.flink_state()
    a1, a2 = out["after_1"], out["after_2"]
    out["same_slice"] = (
        out["replay_1"]["first_tx_id"] == out["replay_2"]["first_tx_id"]
        and out["replay_1"]["last_tx_id"] == out["replay_2"]["last_tx_id"]
    )
    out["additional"] = {k: a2[k] - a1[k] for k in ("alerts", "cases", "case_jobs", "audit_log")}
    out["duplicates_dropped_by_flink_second_pass"] = (a2["duplicates_dropped"] or 0) - (
        a1["duplicates_dropped"] or 0
    )
    out["vacuous"] = a1["alerts"] == 0
    out["passed"] = (
        out["same_slice"]
        and not any(out["additional"].values())
        and out["duplicates_dropped_by_flink_second_pass"] == messages
        and not out["vacuous"]
        and out["drain_1"]["drained"]
        and out["drain_2"]["drained"]
    )
    return out


def layer_b(ds: str, rows: int, version: str, work: Path) -> dict[str, Any]:
    from eval import m05_feed
    from eval.m05_hot_swap import read_scores
    from ops import pipeline, scratch
    from services.common import db, provenance, settings, thresholds
    from stream.settings import BROKERS, SCHEMA_REGISTRY

    work.mkdir(parents=True, exist_ok=True)
    prefix = f"idem{int(time.time())}."
    att = provenance.attest(ds, version, settings.MLFLOW_URI)
    (work / "attestation.json").write_text(json.dumps({"versions": [att]}))
    vectors = m05_feed.feature_rows(ds, FIRST_TX, FIRST_TX + rows)
    topics = {f"{prefix}tx.features": 12, f"{prefix}tx.scores": 12, f"{prefix}tx.dlq": 1}
    scratch.create_topics(topics, BROKERS)
    procs: list = []
    out: dict[str, Any] = {"distinct_tx_ids": rows, "published_times": 2}
    try:
        with pipeline.scratch_database() as dbname:
            pool = db.service_pool(dbname=dbname)
            thresholds.seed_from_yaml(pool, ds, mode="f1_optimal")
            base = ["--topic-prefix", prefix, "--dbname", dbname]
            procs.append(
                pipeline.start_service(
                    "services.scorer.main",
                    [*base, "--attestation", str(work / "attestation.json"),
                     "--summary", str(work / "scorer.json")],
                    work / "scorer.log",
                )
            )  # fmt: skip
            procs.append(
                pipeline.start_service(
                    "services.alerts.main",
                    [*base, "--summary", str(work / "alerts1.json")],
                    work / "alerts1.log",
                )
            )
            time.sleep(10)
            m05_feed.publish(vectors, prefix, BROKERS, SCHEMA_REGISTRY)
            m05_feed.publish(vectors, prefix, BROKERS, SCHEMA_REGISTRY)  # the same vectors again
            pipeline.wait_caught_up(f"{prefix}tx.features", f"{prefix}scorer", BROKERS, 300, procs)
            pipeline.wait_caught_up(f"{prefix}tx.scores", f"{prefix}alerts", BROKERS, 300, procs)
            scores = read_scores(prefix, BROKERS, SCHEMA_REGISTRY)
            out["scores_on_topic"] = len(scores)
            out["duplicates_produced"] = len(scores) - len({s["tx_id"] for s in scores})
            with pool.connection() as c:
                after_first = {
                    t: c.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                    for t in ("alerts", "cases", "case_jobs", "audit_log")
                }
            out["after_two_publishes"] = after_first
            # stop the first alert service, then a FRESH group re-reads every score from the start
            pipeline.stop_service(procs.pop())
            out["alerts_service_1"] = json.loads((work / "alerts1.json").read_text())
            redo = pipeline.start_service(
                "services.alerts.main",
                [*base, "--group", "alerts-redelivery", "--idle-exit", "40",
                 "--summary", str(work / "alerts2.json")],
                work / "alerts2.log",
            )  # fmt: skip
            procs.append(redo)  # stopped in the finally below if it hangs
            redo.wait(timeout=600)
            out["alerts_service_redelivery"] = json.loads((work / "alerts2.json").read_text())
            with pool.connection() as c:
                final = {
                    t: c.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                    for t in ("alerts", "cases", "case_jobs", "audit_log")
                }
            out["after_redelivery"] = final
            pool.close()
    finally:
        for p in reversed(procs):
            pipeline.stop_service(p)
        scratch.delete_topics(list(topics), BROKERS)
    first, redo_s = out["alerts_service_1"], out["alerts_service_redelivery"]
    out["duplicates_suppressed_total"] = (
        first["duplicates_suppressed"] + redo_s["duplicates_suppressed"]
    )
    eligible_deliveries = (
        first["alerts_created"] + first["duplicates_suppressed"]
        + redo_s["alerts_created"] + redo_s["duplicates_suppressed"]
    )  # fmt: skip
    out["eligible_deliveries_seen_by_the_alert_service"] = eligible_deliveries
    out["vacuous"] = final["alerts"] == 0
    out["passed"] = (
        not out["vacuous"]
        and final == after_first
        and redo_s["alerts_created"] == 0
        and final["alerts"] == first["alerts_created"]
        and final["audit_log"] == final["alerts"]
        and out["duplicates_produced"] == rows
        and out["duplicates_suppressed_total"] == eligible_deliveries - final["alerts"]
        # the redelivery group really read the whole topic: every score it saw is accounted for,
        # and every eligible alert of it was a suppressed duplicate (two publishes -> 2 each)
        and redo_s["alerts_created"] + redo_s["duplicates_suppressed"]
        + redo_s["below_threshold"] + redo_s["no_threshold"] == out["scores_on_topic"]
        and redo_s["duplicates_suppressed"] == 2 * final["alerts"]
    )  # fmt: skip
    return out


def main(argv: list[str] | None = None) -> int:
    import mlflow

    from batch.spark import common
    from ml import registry
    from ops import flink_job
    from services.common import settings

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--messages", type=int, default=120_000)
    p.add_argument(
        "--only", choices=["alert_layer", "pipeline"], help="rerun one layer, keep the other"
    )
    p.add_argument("--rows", type=int, default=30000)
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
    work = common.ROOT / "var" / "m05_idempotency"
    out = args.out or common.ROOT / "results" / "M05" / args.ds / "idempotency.json"
    doc: dict[str, Any] = {"dataset": args.ds, "model_version": version}
    if args.only and out.is_file():
        doc = json.loads(out.read_text())  # keep the layer that is not rerun
    for name, fn, arg in (
        ("alert_layer", layer_b, args.rows),
        ("pipeline", layer_a, args.messages),
    ):
        if args.only and name != args.only:
            continue
        try:
            doc[name] = fn(args.ds, arg, version, work)
        except Exception as exc:  # noqa: BLE001 - recorded
            doc[name] = {"passed": False, "error": f"{type(exc).__name__}: {exc}"[:500]}
    doc["passed"] = doc["alert_layer"].get("passed", False) and doc["pipeline"].get("passed", False)
    doc.update(common.provenance())
    common.write_json(out, doc)
    print(f"wrote {out}: passed={doc['passed']}")
    return 0 if doc["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
