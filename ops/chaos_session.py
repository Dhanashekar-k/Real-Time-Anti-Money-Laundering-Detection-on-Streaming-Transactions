"""One scratch pipeline run for M08, with processes that can be killed and started again.

`ChaosSession` is the M05 `Session` (own topic prefix, own database, real connectors, Flink job,
scorer and alert service) plus what a fault run needs:

- the model version is PINNED BY NUMBER (`--model-version`): the scorer never follows an alias, so a
  `champion` move cannot swap the model mid-run (hot swap off);
- every host process (scorer, alerts, both connectors) has a fixed metrics port and can be
  killed with SIGKILL and spawned again with the same arguments; the replayer runs beside them;
- the topics keep records for ever (`retention.ms=-1`): replayed records carry 2022 timestamps,
  and a Redpanda restart rolls segments, so a time-based retention could delete the evidence (D83);
- counters that restart with a killed process are summed across the restarts (`reconcile`).

The same session produces the golden run (no faults) and a fault run; only the callback differs.
Evidence is read from Postgres and from Kafka, never typed. `run_once` is the whole sequence:

    open -> replay (+ faults) -> wait for the replayer -> connectors/Flink catch up -> drain Flink
         -> wait for every consumer group to reach its end -> collect

Nothing here has run against the stack yet (M08 Track A stops at the scaffold: the 20 runs are the
user's call), so every wait has a cap and says what it was waiting for.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
import urllib.request
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from eval.m05_run import Cell, Session
from ops import flink_job, lag_exporter, pipeline, realtime, reconcile, scratch
from services.common import db, provenance, settings, thresholds
from stream.settings import BROKERS

ROOT = Path(__file__).resolve().parents[1]
DS = "hi_small"
SLICE = (
    "2022-09-05",
    "2022-09-07",
)  # a fixed 2-day slice inside the data (not the opening burst, D59)
# Flink source idleness (wall clock) of the chaos, golden and drift runs: OFF. With the real-time
# default (10 s) the source is marked IDLE once the replay is over, and the MAX watermark that
# `stop --drain` sends is then ignored by every downstream operator (an idle channel's watermark is
# dropped): the legs of the last ~2 event-minutes (the out-of-orderness bound) stay in the buffers
# and are never scored, with nothing in the DLQ or tx.late. Measured on the 482,650 messages of
# 2022-09-05: 481,696 scored with idleness 10 s, 482,650 with idleness 0. Idleness also makes
# lateness depend on wall-clock timing, which a run compared with a golden run must not.
IDLENESS_MS = 0
# The scorer predicts with one thread in every run of this harness. `compare` judges scores with
# exact equality, which is only a fair test if the split of work over threads cannot change a bit;
# one thread removes the question. Recorded in the golden run's meta and checked against it.
INFERENCE_THREADS = 1
SPEEDUP = 600  # default: 2 days of event time in ~288 s of wall clock (`make chaos SPEEDUP=`)
METRICS_ADDR = "127.0.0.1"
PORTS = {
    "scorer": 18201,
    "alerts": 18202,
    "replayer": 18203,
    "connector_A": 18111,
    "connector_B": 18112,
}
CONTAINERS = {
    "redpanda": "stream-aml-redpanda-1",
    "flink_tm": "stream-aml-flink-taskmanager-1",
    "flink_jm": "stream-aml-flink-jobmanager-1",
}
FLINK_COUNTERS = ("late_legs", "duplicates_dropped", "orphan_halves")
TOPIC_CONFIG = {"retention.ms": "-1"}
# A read_committed group that has read everything can still sit one offset (the transaction's commit
# marker) short of the high watermark on a topic Flink writes. Not measured yet (TBD): tolerated
# here and reported as `residual_tolerated`, never silently.
TRANSACTIONAL_TOPIC_SUFFIXES = ("tx.features", "tx.late")
MAX_RESPAWNS = 3


class RunInvalid(RuntimeError):
    """The run cannot be compared with the golden run (a process the injector did not kill died)."""


def pinned_model_version(ds: str = DS) -> str:
    """The version the committed thresholds were tuned for (`meta.model_version`)."""
    doc = yaml.safe_load((ROOT / "config" / f"thresholds_{ds}.yaml").read_text())
    return str(doc["meta"]["model_version"])


@dataclass
class ProcSpec:
    module: str
    args: list[str]
    log: Path


@dataclass
class MetricWatcher:
    """Scrapes one /metrics URL every second and keeps a `ResetAwareCounter` per wanted name."""

    url: str
    names: tuple[str, ...]
    counters: dict[str, reconcile.ResetAwareCounter] = field(default_factory=dict)
    failures: int = 0
    _stop: threading.Event = field(default_factory=threading.Event)
    _thread: threading.Thread | None = None

    def __post_init__(self) -> None:
        self.counters = {n: reconcile.ResetAwareCounter() for n in self.names}

    def poll(self) -> None:
        try:
            text = urllib.request.urlopen(self.url, timeout=2).read().decode()
        except Exception:  # noqa: BLE001 - the process may be down (that is the fault)
            self.failures += 1
            return
        for name, value in reconcile.parse_prometheus(text, self.names).items():
            self.counters[name].observe(value)

    def start(self, every_s: float = 1.0) -> MetricWatcher:
        def loop() -> None:
            while not self._stop.is_set():
                self.poll()
                self._stop.wait(every_s)

        self._thread = threading.Thread(target=loop, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)
        self.poll()  # one last reading

    def totals(self) -> dict[str, Any]:
        return {
            n: {"total": c.total, "restarts_seen": c.resets, "samples": c.samples}
            for n, c in self.counters.items()
        }


@dataclass
class FlinkWatcher:
    """Reads Flink's three counters through REST every 2 s; sums them across job restarts."""

    job_id: str
    counters: dict[str, reconcile.ResetAwareCounter] = field(default_factory=dict)
    _stop: threading.Event = field(default_factory=threading.Event)
    _thread: threading.Thread | None = None

    def __post_init__(self) -> None:
        self.counters = {n: reconcile.ResetAwareCounter() for n in FLINK_COUNTERS}

    def poll(self) -> None:
        try:
            got = flink_job.metric_sums(self.job_id, FLINK_COUNTERS)
        except Exception:  # noqa: BLE001 - the TaskManager is down or the job restarting
            return
        for name, value in got.items():
            if value is not None:
                self.counters[name].observe(value)

    def start(self, every_s: float = 2.0) -> FlinkWatcher:
        def loop() -> None:
            while not self._stop.is_set():
                self.poll()
                self._stop.wait(every_s)

        self._thread = threading.Thread(target=loop, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)

    def totals(self) -> dict[str, Any]:
        return {
            n: {"total": c.total, "restarts_seen": c.resets, "samples": c.samples}
            for n, c in self.counters.items()
        }


class ChaosSession(Session):
    def __init__(
        self,
        label: str,
        work: Path,
        version: str,
        *,
        slice_days: tuple[str, str] = SLICE,
        speedup: int = SPEEDUP,
        idleness_ms: int = IDLENESS_MS,
    ) -> None:
        cell = Cell(
            mode="eos",
            ckpt="5s",
            rate=0,
            messages=0,
            first_day=slice_days[0],
            last_day=slice_days[1],
        )
        super().__init__(cell, work, version)
        self.label, self.slice_days, self.speedup = label, slice_days, speedup
        self.idleness_ms = idleness_ms
        self.prefix = f"m8{label}."
        self.specs: dict[str, ProcSpec] = {}
        self.proc: dict[str, subprocess.Popen] = {}
        self.deliberately_down: set[str] = set()
        self.unexpected: list[dict[str, Any]] = []
        self.respawns: dict[str, int] = {}
        self.replayer: subprocess.Popen | None = None
        self.replayer_args: list[str] = []  # e.g. `--shift ...` (the drift experiment)
        self.replay_started_wall_ms: int | None = None
        self.watchers: dict[str, MetricWatcher] = {}
        self.flink_watcher: FlinkWatcher | None = None
        self._lock = threading.Lock()

    # -- lifecycle ---------------------------------------------------------------------------
    @contextmanager
    def open(self) -> Iterator[ChaosSession]:
        self.work.mkdir(parents=True, exist_ok=True)
        att = provenance.attest(DS, self.version, settings.MLFLOW_URI)
        (self.work / "attestation.json").write_text(json.dumps({"versions": [att]}))
        self.topics = {
            **scratch.input_topics(self.prefix),
            **scratch.output_topics(self.prefix),
            f"{self.prefix}tx.scores": 12,
        }
        scratch.create_topics(self.topics, BROKERS, config=TOPIC_CONFIG)
        try:
            with pipeline.scratch_database(prefix="aml_m08") as dbname:
                self.dbname = dbname
                self.pool = db.service_pool(dbname=dbname)
                thresholds.seed_from_yaml(self.pool, DS, mode="f1_optimal")
                self._start_services()
                self._start_job()
                yield self
        finally:
            self._teardown()

    def _define_specs(self) -> None:
        base = ["--topic-prefix", self.prefix, "--dbname", self.dbname]
        w = self.work
        self.specs["scorer"] = ProcSpec(
            "services.scorer.main",
            [*base, "--attestation", str(w / "attestation.json"), "--model-version", self.version,
             "--inference-threads", str(INFERENCE_THREADS),
             "--metrics-port", str(PORTS["scorer"]), "--summary", str(w / "scorer.json")],
            w / "scorer.log",
        )  # fmt: skip
        self.specs["alerts"] = ProcSpec(
            "services.alerts.main",
            [*base, "--metrics-port", str(PORTS["alerts"]), "--summary", str(w / "alerts.json")],
            w / "alerts.log",
        )  # fmt: skip
        for bank in ("A", "B"):
            self.specs[f"connector_{bank}"] = ProcSpec(
                "stream.connectors.run",
                ["--bank", bank, "--topic-prefix", self.prefix,
                 "--group", f"{self.prefix}rt-{bank.lower()}", "--idle-exit", "0",
                 "--metrics-port", str(PORTS[f"connector_{bank}"]),
                 "--summary", str(w / f"connector_{bank}.json")],
                w / f"connector_{bank}.log",
            )  # fmt: skip

    def spawn(self, name: str) -> subprocess.Popen:
        spec = self.specs[name]
        env = {**os.environ, "AML_METRICS_ADDR": METRICS_ADDR}
        spec.log.parent.mkdir(parents=True, exist_ok=True)
        proc = subprocess.Popen(
            [sys.executable, "-m", spec.module, *spec.args],
            cwd=ROOT, stdout=open(spec.log, "ab"), stderr=subprocess.STDOUT, env=env,
            start_new_session=True,
        )  # fmt: skip
        with self._lock:
            self.proc[name] = proc
            self.deliberately_down.discard(name)
        return proc

    def kill(self, name: str, sig: int = signal.SIGKILL) -> int | None:
        """Kill a process the way a crash would (no `finally`, no flush). Returns its pid."""
        with self._lock:
            proc = self.proc.get(name)
            self.deliberately_down.add(name)
        if proc is None or proc.poll() is not None:
            return None
        if name in self.watchers:
            self.watchers[name].poll()  # the last reading before the counters are lost
        proc.send_signal(sig)
        proc.wait(timeout=30)
        return proc.pid

    def _start_services(self) -> None:
        self._define_specs()
        for name in ("scorer", "alerts"):
            self.spawn(name)
        self.watchers["alerts"] = MetricWatcher(
            f"http://{METRICS_ADDR}:{PORTS['alerts']}/metrics",
            ("duplicates_suppressed_total", "alerts_created_total", "records_in_total"),
        ).start()
        self.watchers["scorer"] = MetricWatcher(
            f"http://{METRICS_ADDR}:{PORTS['scorer']}/metrics",
            ("rows_scored_total", "records_in_total"),
        ).start()
        time.sleep(10)
        self._check_alive("at start")

    def _start_job(self) -> None:
        args = flink_job.build_job_args(
            mode=self.cell.mode,
            checkpoint_ms=flink_job.parse_interval_ms(self.cell.ckpt),
            run_id=self.prefix.replace(".", "-") + "run",
            topic_prefix=self.prefix,
            output_prefix=self.prefix,
            idleness_ms=self.idleness_ms,
        )
        self.job_id = flink_job.deploy(args)
        deadline = time.monotonic() + 120
        while realtime.job_state(self.job_id) != "RUNNING":
            if time.monotonic() > deadline:
                raise TimeoutError("the job did not reach RUNNING in 120 s")
            time.sleep(1)
        self.flink_group = f"{self.prefix}aml-features-{self.prefix.replace('.', '-')}run"
        self.flink_watcher = FlinkWatcher(self.job_id).start()
        for bank in ("A", "B"):
            self.spawn(f"connector_{bank}")
        time.sleep(realtime.JOIN_WAIT_S)
        self._check_alive("at start")

    def _teardown(self) -> None:
        for w in self.watchers.values():
            w.stop()
        if self.flink_watcher:
            self.flink_watcher.stop()
        procs = list(self.proc.values()) + ([self.replayer] if self.replayer else [])
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
        if self.pool:
            try:
                self.pool.close()
            except Exception:  # noqa: BLE001
                pass
        if self.job_id:
            try:
                if realtime.job_state(self.job_id) in flink_job.LIVE_STATES:
                    realtime.cancel_job(self.job_id)
            except Exception:  # noqa: BLE001 - the next run refuses a live job and says so
                pass
        try:
            scratch.delete_topics(list(self.topics), BROKERS)
        except Exception:  # noqa: BLE001
            pass

    # -- supervision -------------------------------------------------------------------------
    def _check_alive(self, when: str) -> None:
        dead = [
            n
            for n, p in self.proc.items()
            if p.poll() is not None and n not in self.deliberately_down
        ]
        if dead:
            raise RuntimeError(f"{dead} exited {when}: see {self.work}/*.log")

    def supervise(self) -> None:
        """Respawn a process that died and was NOT killed by the injector, and record it: that is a
        finding (a crash the faults did not cause). Past MAX_RESPAWNS the run is invalid."""
        with self._lock:
            items = list(self.proc.items())
        for name, p in items:
            rc = p.poll()
            if rc is None or name in self.deliberately_down:
                continue
            n = self.respawns[name] = self.respawns.get(name, 0) + 1
            self.unexpected.append(
                {
                    "process": name,
                    "returncode": rc,
                    "at_wall_ms": int(time.time() * 1000),
                    "respawn": n,
                }
            )
            if n > MAX_RESPAWNS:
                raise RunInvalid(f"{name} keeps dying (exit {rc}); see {self.specs[name].log}")
            self.spawn(name)

    # -- the replay --------------------------------------------------------------------------
    def start_replay(self) -> None:
        tag = f"chaos_{self.label}"
        out = self.work / "replay"
        out.mkdir(parents=True, exist_ok=True)
        self.replay_tag, self.replay_dir = tag, out
        self.replay_started_wall_ms = int(time.time() * 1000)
        self.replayer = subprocess.Popen(
            [sys.executable, "-m", "stream.replayer.replayer", "--ds", DS,
             "--from", self.slice_days[0], "--to", self.slice_days[1],
             "--speedup", str(self.speedup), "--topic-prefix", self.prefix, "--run", tag,
             "--out-dir", str(out), "--metrics-port", str(PORTS["replayer"]),
             *self.replayer_args],
            cwd=ROOT, stdout=open(self.work / "replayer.log", "ab"), stderr=subprocess.STDOUT,
            env={**os.environ, "AML_METRICS_ADDR": METRICS_ADDR},
        )  # fmt: skip

    def wait_replay(self, cap_s: float = 3600.0) -> dict[str, Any]:
        """Wait for the replayer, supervising the other processes meanwhile."""
        assert self.replayer is not None
        t0 = time.monotonic()
        while self.replayer.poll() is None:
            if time.monotonic() - t0 > cap_s:
                self.replayer.kill()
                raise TimeoutError(f"the replayer did not finish in {cap_s:.0f} s")
            self.supervise()
            time.sleep(1)
        seconds = time.monotonic() - t0
        if self.replayer.returncode != 0:
            raise RunInvalid(f"the replayer exited {self.replayer.returncode}: see replayer.log")
        summary = json.loads((self.replay_dir / f"replay_{self.replay_tag}.json").read_text())
        return {
            "wall_seconds": round(seconds, 1),
            "messages": summary["total_messages"],
            "first_tx_id": summary["first_tx_id"],
            "last_tx_id": summary["last_tx_id"],
            "achieved_messages_per_second": summary["achieved_messages_per_second"],
        }

    # -- draining ----------------------------------------------------------------------------
    def lag_rows(self) -> list[dict[str, Any]]:
        snap = lag_exporter.Sampler(BROKERS).collect()
        return [
            {"group": g, "topic": t, "partition": p, "committed": c, "lag": lag}
            for g, t, p, c, lag in snap["rows"]
            if g.startswith(self.prefix)
        ]

    def wait_lag_zero(self, cap_s: float, gate: Callable[[str, str], bool]) -> dict[str, Any]:
        """Until every (group, topic) that `gate` selects has lag 0 on every partition, with the
        transactional-topic allowance of one offset per partition. Returns what it saw last."""
        t0 = time.monotonic()
        while True:
            self.supervise()
            rows = [r for r in self.lag_rows() if gate(r["group"], r["topic"])]
            over, tolerated = [], 0
            for r in rows:
                allowed = 1 if r["topic"].endswith(TRANSACTIONAL_TOPIC_SUFFIXES) else 0
                if r["lag"] > allowed:
                    over.append(r)
                elif r["lag"]:
                    tolerated += r["lag"]
            if rows and not over:
                return {
                    "seconds": round(time.monotonic() - t0, 1),
                    "partitions_checked": len(rows),
                    "residual_tolerated": tolerated,
                }
            if time.monotonic() - t0 > cap_s:
                raise TimeoutError(f"lag not 0 after {cap_s:.0f} s; still behind: {over[:5]}")
            time.sleep(2)

    def finish(self, cap_s: float = 1800.0) -> dict[str, Any]:
        """After the replayer: connectors and Flink catch up, Flink drains, the rest catch up."""
        out: dict[str, Any] = {}
        canonical = f"{self.prefix}tx.canonical"
        out["connectors_caught_up"] = self.wait_lag_zero(
            cap_s, lambda g, t: g.startswith(f"{self.prefix}rt-")
        )
        out["flink_read_canonical"] = self.wait_lag_zero(cap_s, lambda g, t: t == canonical)
        t0 = time.monotonic()
        self.supervise()
        out["flink_stopped"] = flink_job.stop()
        deadline = time.monotonic() + 900
        while realtime.job_state(self.job_id) in flink_job.LIVE_STATES:
            if time.monotonic() > deadline:
                raise TimeoutError("the Flink job did not finish 900 s after stop --drain")
            time.sleep(1)
        out["flink_final_state"] = realtime.job_state(self.job_id)
        out["flink_drain_seconds"] = round(time.monotonic() - t0, 1)
        out["consumers_caught_up"] = self.wait_lag_zero(
            cap_s,
            lambda g, t: g in (f"{self.prefix}scorer", f"{self.prefix}alerts"),
        )
        return out

    # -- evidence ----------------------------------------------------------------------------
    def collect(self) -> tuple[reconcile.Actual, dict[str, Any]]:
        for w in self.watchers.values():
            w.poll()
        if self.flink_watcher:
            self.flink_watcher.poll()
        actual, versions = reconcile.build_actual(self.pool, f"{self.prefix}tx.scores", BROKERS)
        with self.pool.connection() as c:
            thr = c.execute(
                "SELECT bank_id, threshold_version, model_version, threshold FROM bank_thresholds "
                "ORDER BY bank_id"
            ).fetchall()
        evidence = {
            "alerts": len(actual.alerts),
            "cases": len(actual.case_keys),
            "score_records": len(actual.score_records),
            "distinct_scored_tx_ids": len({t for t, _ in actual.score_records}),
            "model_versions_in_tx_scores": versions,
            "pinned_model_version": self.version,
            "thresholds": [
                {"bank": b, "threshold_version": tv, "model_version": mv, "threshold": float(v)}
                for b, tv, mv, v in thr
            ],
            "duplicates_suppressed": self.watchers["alerts"].totals()[
                "duplicates_suppressed_total"
            ],
            "alert_service": self.watchers["alerts"].totals(),
            "scorer": self.watchers["scorer"].totals(),
            "flink": self.flink_watcher.totals() if self.flink_watcher else None,
            "flink_checkpoints": flink_job.checkpoint_counts(self.job_id),
            "tx_dlq_records": scratch.count_committed(f"{self.prefix}tx.dlq", BROKERS),
            "tx_late_records": scratch.count_committed(f"{self.prefix}tx.late", BROKERS),
            "unexpected_process_exits": self.unexpected,
            "lower_bound_note": (
                "counters of a killed process are summed across restarts from scrapes taken every "
                "1 s (alerts, scorer) or 2 s (Flink): what was counted after the last scrape and "
                "before the kill is not in them"
            ),
        }
        return actual, evidence


# --- golden run and the shared run function --------------------------------------------------


def run_once(
    label: str,
    work: Path,
    version: str,
    inject: Callable[[ChaosSession], Any] | None = None,
    *,
    slice_days: tuple[str, str] = SLICE,
    speedup: int = SPEEDUP,
) -> dict[str, Any]:
    """Replay the slice (with `inject(session)` running beside it, if given), drain, collect.

    `inject` is called after the replay started and must return quickly: it starts its own thread.
    Returns {"actual", "evidence", "replay", "drain", "inject"} (`actual` is a reconcile.Actual).
    """
    session = ChaosSession(label, work, version, slice_days=slice_days, speedup=speedup)
    with session.open():
        session.start_replay()
        handle = inject(session) if inject else None
        replay = session.wait_replay()
        injected = handle.finish() if handle is not None else None
        drain = session.finish()
        actual, evidence = session.collect()
    return {
        "actual": actual,
        "evidence": evidence,
        "replay": replay,
        "drain": drain,
        "inject": injected,
    }


def preflight() -> list[str]:
    """Reasons a run cannot start (empty = go). Checks the things that would corrupt a run."""
    import socket

    problems = []
    for name, port in PORTS.items():
        with socket.socket() as s:
            if s.connect_ex((METRICS_ADDR, port)) == 0:
                problems.append(f"port {port} ({name}) is in use: stop `make apps` / connectors")
    if flink_job.feature_jobs(states=flink_job.LIVE_STATES):
        problems.append("a Flink feature job is live: `make flink-stop` first")
    ps = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}"], capture_output=True, text=True, check=False
    ).stdout.split()
    for needed in CONTAINERS.values():
        if needed not in ps:
            problems.append(f"container {needed} is not running: `make up`")
    for compose_connector in ("stream-aml-connector-a-1", "stream-aml-connector-b-1"):
        if compose_connector in ps:
            problems.append(f"{compose_connector} is running: it would also read the topics")
    return problems


def golden_main(
    force: bool = False, model_version: str | None = None, speedup: int = SPEEDUP
) -> int:
    """`make golden-run`: the no-fault reference, cached in results/M08/golden/."""
    from batch.spark import common

    cache = reconcile.GOLDEN_DIR / "expected.json"
    if cache.is_file() and not force:
        print(f"golden run cached: {cache} (--force to recompute)")
        return 0
    common.require_data_root()
    problems = preflight()
    if problems:
        print("\n".join(problems), file=sys.stderr)
        return 2
    version = model_version or pinned_model_version()
    work = ROOT / "var" / "chaos" / "golden"
    result = run_once("gold", work, version, speedup=speedup)
    expected = reconcile.expected_from_actual(result["actual"])
    meta = {
        "dataset": DS,
        "slice": list(SLICE),
        "speedup": speedup,
        "model_version": version,
        "pacing": f"speedup:{speedup}",
        "flink": {"mode": "eos", "checkpoint": "5s", "idleness_ms": IDLENESS_MS},
        "scorer": {"inference_threads": INFERENCE_THREADS},
        "replay": result["replay"],
        "drain": result["drain"],
        "evidence": result["evidence"],
        "faults": 0,
        **common.provenance(),
    }
    path = reconcile.write_expected(expected, meta)
    reconcile.save_actual(result["actual"], work)  # the golden run's own evidence, kept
    print(f"golden run: {len(expected.alerts)} alerts, {len(expected.scores)} scores -> {path}")
    return 0


def check_golden_matches(
    meta: Mapping[str, Any],
    version: str,
    speedup: int,
    slice_days,
    idleness_ms: int = IDLENESS_MS,
    inference_threads: int = INFERENCE_THREADS,
) -> None:
    """A fault run is only comparable with a golden run of the same slice, model, pacing, source
    idleness and scorer inference threads (scores are compared exactly)."""
    want = {
        "model_version": version,
        "speedup": speedup,
        "slice": list(slice_days),
        "idleness_ms": idleness_ms,
        "inference_threads": inference_threads,
    }
    got = {k: meta.get(k) for k in want}
    got["idleness_ms"] = (meta.get("flink") or {}).get("idleness_ms")
    got["inference_threads"] = (meta.get("scorer") or {}).get("inference_threads")
    if got != want:
        raise RuntimeError(
            f"the cached golden run is for {got}, this run is {want}: make golden-run"
        )
