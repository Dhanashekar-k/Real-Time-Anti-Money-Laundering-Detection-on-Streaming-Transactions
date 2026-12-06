"""One scratch pipeline run for M05: connectors -> Flink -> scorer -> alert service -> Postgres.

`Session` builds everything under its own topic prefix and database (so the unique key on
`alerts.tx_id` cannot hide anything across runs), and tears it all down. The latency matrix and
the idempotency evidence both use it. The cell definition is in `Cell`; what is measured is read
from the database and from Kafka offsets, never typed.
"""

from __future__ import annotations

import json
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from batch.spark import common
from ops import flink_job, pipeline, realtime, scratch
from services.common import db, provenance, settings, thresholds
from stream.settings import BROKERS

ROOT = common.ROOT
DRAIN_CAP_S = 900.0
STABLE_S = 45.0
STAGES = {
    "replay_to_connector": "connector_ts_ms - replay_emit_ts_ms",
    "connector_to_features": "features_ts_ms - connector_ts_ms",
    "features_to_scored": "scored_ts_ms - features_ts_ms",
    "scored_to_alert": "alert_ts_ms - scored_ts_ms",
    "end_to_end": "latency_ms",
}


@dataclass(frozen=True)
class Cell:
    mode: str  # eos | alo
    ckpt: str  # 1s | 5s | 10s ...
    rate: int  # offered msgs/s (total over both banks)
    messages: int  # replayed messages in the measured window
    first_day: str = "2022-09-01"
    last_day: str = "2022-09-19"
    warm_first_day: str | None = None  # a warm-up replay before the measured window
    warm_last_day: str | None = None
    warm_messages: int | None = None
    warm_rate: int | None = None
    parallelism: int | None = None
    owners: int = 2  # 3 = banks A, B and C (D87 b); `thresholds` then names the owners-3 file
    thresholds: str | None = None  # a thresholds JSON/YAML (relative to the repo) to seed instead
    thresholds_mode: str = "f1_optimal"
    thresholds_version: str | None = None


class Session:
    def __init__(self, cell: Cell, work: Path, version: str) -> None:
        self.cell, self.work, self.version = cell, work, version
        from stream.replayer import owners as owners_mod

        self.banks = owners_mod.bank_names(cell.owners)
        self.prefix = f"m5{int(time.time())}."
        self.dbname = ""
        self.pool: Any = None
        self.procs: list = []
        self.conns: dict = {}
        self.job_id: str | None = None
        self.poller: Any = None
        self.topics: dict[str, int] = {}
        self.series: list[dict[str, Any]] = []

    # -- lifecycle ----------------------------------------------------------------------------
    @contextmanager
    def open(self):
        self.work.mkdir(parents=True, exist_ok=True)
        att = provenance.attest("hi_small", self.version, settings.MLFLOW_URI)
        (self.work / "attestation.json").write_text(json.dumps({"versions": [att]}))
        self.topics = {
            **scratch.input_topics(self.prefix, self.banks),
            **scratch.output_topics(self.prefix),
            f"{self.prefix}tx.scores": 12,
        }
        scratch.create_topics(self.topics, BROKERS)
        try:
            with pipeline.scratch_database() as dbname:
                self.dbname = dbname
                self.pool = db.service_pool(dbname=dbname)
                c = self.cell
                thresholds.seed_from_yaml(
                    self.pool, "hi_small", mode=c.thresholds_mode, version=c.thresholds_version,
                    path=ROOT / c.thresholds if c.thresholds else None,
                )  # fmt: skip
                self._start_services()
                self._start_job()
                yield self
        finally:
            self._teardown()

    def _start_services(self) -> None:
        a = ["--topic-prefix", self.prefix, "--dbname", self.dbname]
        self.procs.append(
            pipeline.start_service(
                "services.scorer.main",
                [*a, "--attestation", str(self.work / "attestation.json"),
                 "--summary", str(self.work / "scorer.json")],
                self.work / "scorer.log",
            )
        )  # fmt: skip
        self.procs.append(
            pipeline.start_service(
                "services.alerts.main",
                [*a, "--summary", str(self.work / "alerts.json")],
                self.work / "alerts.log",
            )
        )
        time.sleep(10)
        for p in self.procs:
            if p.poll() is not None:
                raise RuntimeError(f"a service exited at start ({p.returncode}): see {self.work}")

    def _start_job(self) -> None:
        args = flink_job.build_job_args(
            mode=self.cell.mode,
            checkpoint_ms=flink_job.parse_interval_ms(self.cell.ckpt),
            run_id=self.prefix.replace(".", "-") + "run",
            topic_prefix=self.prefix,
            output_prefix=self.prefix,
            parallelism=self.cell.parallelism,
        )
        self.job_id = flink_job.deploy(args)
        deadline = time.monotonic() + 120
        while realtime.job_state(self.job_id) != "RUNNING":
            if time.monotonic() > deadline:
                raise TimeoutError("the job did not reach RUNNING in 120 s")
            time.sleep(1)
        self.flink_group = f"{self.prefix}aml-features-{self.prefix.replace('.', '-')}run"
        self.poller = flink_job.MetricsPoller(
            self.job_id, ("late_legs", "orphan_halves", "duplicates_dropped")
        ).start()
        self.conns = realtime.start_connectors(self.prefix, self.work / "connectors", self.banks)

    def _teardown(self) -> None:
        if self.poller:
            self.poller.stop()
        realtime.stop_processes(self.conns)
        for p in reversed(self.procs):
            pipeline.stop_service(p)
        if self.pool:
            try:
                self.pool.close()
            except Exception:  # noqa: BLE001
                pass
        if self.job_id:
            try:
                realtime.cancel_job(self.job_id)
            except Exception:  # noqa: BLE001 - the next run refuses a live job and says so
                pass
        scratch.delete_topics(list(self.topics), BROKERS)

    # -- replay and observation ---------------------------------------------------------------
    def replay(self, first_day: str, last_day: str, pacing: str, max_messages: int | None, tag: str,
               sample: bool = True) -> dict[str, Any]:  # fmt: skip
        """Run the replayer to completion; sample the backlog every 5 s while it runs."""
        proc = realtime.start_replayer(
            self.prefix, first_day, last_day, pacing, self.work / f"replay_{tag}", tag,
            max_messages, owners=self.cell.owners,
        )  # fmt: skip
        started_wall_ms = int(time.time() * 1000)
        t0 = time.monotonic()
        try:
            while proc.poll() is None:
                if sample:
                    self.series.append(self._sample(t0, tag))
                time.sleep(max(0.0, 5 - (time.monotonic() - t0) % 5))
        finally:
            realtime.stop_processes([proc])  # an exception in a sample must not orphan the replayer
        if proc.returncode != 0:
            raise RuntimeError(f"the replayer exited {proc.returncode}")
        summary = json.loads((self.work / f"replay_{tag}" / f"replay_{tag}.json").read_text())
        return {
            "tag": tag,
            "started_wall_ms": started_wall_ms,
            "ended_wall_ms": int(time.time() * 1000),
            "messages": summary["total_messages"],
            "seconds": summary["duration_seconds"],
            "achieved_msgs_per_s": summary["achieved_messages_per_second"],
            "first_tx_id": summary["first_tx_id"],
            "last_tx_id": summary["last_tx_id"],
        }

    def _sample(self, t0: float, tag: str) -> dict[str, Any]:
        topic = f"{self.prefix}tx.canonical"
        scores = f"{self.prefix}tx.scores"
        canon = realtime.high_watermark_total(topic, BROKERS)
        return {
            "tag": tag,
            "t": round(time.monotonic() - t0, 3),
            "canonical": canon,
            "flink_committed": realtime.committed_total(topic, self.flink_group, BROKERS),
            "scores": realtime.high_watermark_total(scores, BROKERS),
            "alerts_committed": realtime.committed_total(scores, f"{self.prefix}alerts", BROKERS),
        }

    def drain(self, cap_s: float = DRAIN_CAP_S) -> dict[str, Any]:
        """Wait until every stage has caught up and the number of scores stopped growing."""
        topic = f"{self.prefix}tx.canonical"
        scores = f"{self.prefix}tx.scores"
        start = time.monotonic()
        last_scores, stable_since = -1, time.monotonic()
        while time.monotonic() - start < cap_s:
            for p in self.procs:
                if p.poll() is not None:
                    raise RuntimeError(f"a service exited ({p.returncode}) while draining")
            if realtime.job_state(self.job_id) != "RUNNING":
                raise RuntimeError(f"the Flink job is {realtime.job_state(self.job_id)}")
            for bank, proc in self.conns.items():
                if proc.poll() is not None:
                    raise RuntimeError(f"connector {bank} exited ({proc.returncode})")
            canon = realtime.high_watermark_total(topic, BROKERS)
            committed = realtime.committed_total(topic, self.flink_group, BROKERS) or 0
            sc = realtime.high_watermark_total(scores, BROKERS)
            alerts_c = realtime.committed_total(scores, f"{self.prefix}alerts", BROKERS) or 0
            if sc != last_scores:
                last_scores, stable_since = sc, time.monotonic()
            if (
                committed >= canon
                and alerts_c >= sc
                and time.monotonic() - stable_since >= STABLE_S
            ):
                return {"drained": True, "seconds": round(time.monotonic() - start, 1),
                        "canonical": canon, "scores": sc}  # fmt: skip
            time.sleep(2)
        return {"drained": False, "seconds": round(time.monotonic() - start, 1),
                "canonical": canon, "scores": sc, "flink_committed": committed,
                "alerts_committed": alerts_c}  # fmt: skip

    # -- results ------------------------------------------------------------------------------
    def counts(self) -> dict[str, int]:
        with self.pool.connection() as c:
            return {
                "alerts": c.execute("SELECT count(*) FROM alerts").fetchone()[0],
                "cases": c.execute("SELECT count(*) FROM cases").fetchone()[0],
                "case_jobs": c.execute("SELECT count(*) FROM case_jobs").fetchone()[0],
                "audit_log": c.execute("SELECT count(*) FROM audit_log").fetchone()[0],
            }

    def latency(self, since_ms: int | None, steady_before_ms: int | None) -> dict[str, Any]:
        """p50/p95/p99 of each stage over the alerts emitted at or after `since_ms` (the measured
        window: a warm-up phase before it is NOT counted), and over those before the steady cut."""
        out: dict[str, Any] = {}
        since = since_ms if since_ms is not None else 0
        for which, where, params in (
            ("all_alerts", "replay_emit_ts_ms >= %s", (since,)),
            ("steady", "replay_emit_ts_ms >= %s AND replay_emit_ts_ms <= %s",
             (since, steady_before_ms)),
        ):  # fmt: skip
            if which == "steady" and steady_before_ms is None:
                continue
            block: dict[str, Any] = {}
            with self.pool.connection() as c:
                n = c.execute(f"SELECT count(*) FROM alerts WHERE {where}", params).fetchone()[0]
                block["alerts"] = n
                for name, expr in STAGES.items():
                    row = c.execute(
                        "SELECT percentile_cont(ARRAY[0.5, 0.95, 0.99]) WITHIN GROUP "
                        f"(ORDER BY {expr}), max({expr}) FROM alerts WHERE {where}",
                        params,
                    ).fetchone()
                    p = row[0] or [None, None, None]
                    block[name] = {"p50": p[0], "p95": p[1], "p99": p[2], "max": row[1]}
            out[which] = block
        return out

    def alert_ids(self, since_ms: int) -> list[int]:
        with self.pool.connection() as c:
            rows = c.execute(
                "SELECT tx_id FROM alerts WHERE replay_emit_ts_ms >= %s ORDER BY tx_id", (since_ms,)
            ).fetchall()
        return [r[0] for r in rows]

    def flink_state(self) -> dict[str, Any]:
        return {
            "job_state": realtime.job_state(self.job_id),
            "checkpoints": flink_job.checkpoint_counts(self.job_id),
            "counters": dict(self.poller.best),
            "tx_late_messages": scratch.count_committed(f"{self.prefix}tx.late", BROKERS),
        }
