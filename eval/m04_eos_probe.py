"""M04 preflight P1(b): does exactly-once survive a TaskManager kill on Redpanda?

    uv run python -m eval.m04_eos_probe                # 3 EOS runs + 1 ALO run
    uv run python -m eval.m04_eos_probe --runs eos     # one EOS run (smoke)

Writes results/M04/hi_small/preflight_eos.json. Needs `make up` (Flink and Redpanda) and Maven.

The probe job (tests/parity/preflight/eos_probe) is stateless Kafka -> Kafka with 5 s checkpoints.
For each run: scratch topics, the job submitted with `docker cp` + `flink run`, a producer writing
sequential ids at a fixed rate, the TaskManager killed with `docker kill` at a random time and
started again with `docker start` a few seconds later (no compose change), a live `read_committed`
consumer logging when output becomes visible, and at the end a fresh full read of the output with
`read_committed` (the verdict) and with `read_uncommitted` (what an unsafe consumer would see).
The verdict uses eval.m04_exactly_once. The ids are 0..N-1; nothing here touches a data file.

What it does NOT check: the Avro/registry serialisation of the real job (step 5), state, or a long
outage. The Flink REST API at 127.0.0.1:8081 is used read-only except for cancelling the probe job.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import re
import subprocess
import threading
import time
import urllib.request
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from eval.m04_exactly_once import exactly_once_report

JM = "stream-aml-flink-jobmanager-1"
TM = "stream-aml-flink-taskmanager-1"
FLINK_REST = "http://127.0.0.1:8081"
INTERNAL_BROKERS = "redpanda:9092"  # as the Flink containers see Redpanda
JAR_IN_CONTAINER = "/tmp/eos-probe.jar"
MAIN_CLASS = "com.streamaml.probe.EosProbe"
PROBE_DIR = Path("tests/parity/preflight/eos_probe")
PARTITIONS = 4


def sh(*cmd: str, timeout: float = 300.0) -> str:
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False)
    if out.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} -> {out.returncode}: {out.stderr[-1500:]}")
    return out.stdout


def rest(path: str, method: str = "GET") -> Any:
    req = urllib.request.Request(FLINK_REST + path, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:  # noqa: S310 - fixed local URL
        body = resp.read()
    return json.loads(body) if body else None


def build_jar(root: Path) -> Path:
    sh("mvn", "-B", "-q", "-f", str(root / PROBE_DIR / "pom.xml"), "package", timeout=900)
    return root / PROBE_DIR / "target" / "eos-probe-0.1.0.jar"


def taskmanagers() -> int:
    try:
        return len(rest("/taskmanagers")["taskmanagers"])
    except Exception:  # noqa: BLE001 - the JobManager may be momentarily unreachable
        return -1


def tm_ids() -> set[str]:
    """Resource ids of the registered TaskManagers (empty if the JobManager is unreachable)."""
    try:
        return {t["id"] for t in rest("/taskmanagers")["taskmanagers"]}
    except Exception:  # noqa: BLE001
        return set()


def wait_for(predicate: Any, timeout: float, every: float = 1.0) -> float | None:
    """Seconds until predicate() is true, or None on timeout."""
    start = time.time()
    while time.time() - start < timeout:
        if predicate():
            return time.time() - start
        time.sleep(every)
    return None


class Monitor(threading.Thread):
    """A live read_committed consumer: when (wall time) did which output ids become visible."""

    def __init__(self, brokers: str, topic: str, partitions: int) -> None:
        super().__init__(daemon=True)
        from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition

        from stream.settings import CLIENT_CONFIG

        self.stop_event = threading.Event()
        self.timeline: list[tuple[float, int]] = []  # (time, cumulative records)
        self.ids: list[int] = []
        self.consumer = Consumer(
            {
                "bootstrap.servers": brokers,
                **CLIENT_CONFIG,
                "group.id": f"m04-eos-monitor-{time.time_ns()}",
                "enable.auto.commit": False,
                "isolation.level": "read_committed",
                "auto.offset.reset": "earliest",
            }
        )
        self.consumer.assign(
            [TopicPartition(topic, p, OFFSET_BEGINNING) for p in range(partitions)]
        )

    def run(self) -> None:
        while not self.stop_event.is_set():
            batch = self.consumer.consume(5000, 0.2)
            got = 0
            for msg in batch:
                if msg.error() is None:
                    self.ids.append(int(msg.value()))
                    got += 1
            if got:
                self.timeline.append((time.time(), len(self.ids)))
        self.consumer.close()


def read_all(brokers: str, topic: str, partitions: int, isolation: str) -> list[int]:
    """Every record id currently in `topic` (to the end of each partition), in `isolation`."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

    from stream.settings import CLIENT_CONFIG

    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            **CLIENT_CONFIG,
            "group.id": f"m04-eos-verify-{time.time_ns()}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": isolation,
            "auto.offset.reset": "earliest",
        }
    )
    ids: list[int] = []
    try:
        consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in range(partitions)])
        pending = set(range(partitions))
        deadline = time.time() + 120
        while pending and time.time() < deadline:
            for msg in consumer.consume(5000, 1.0):
                error = msg.error()
                if error is None:
                    ids.append(int(msg.value()))
                elif error.code() == KafkaError._PARTITION_EOF:
                    pending.discard(msg.partition())
                else:
                    raise RuntimeError(str(error))
        if pending:
            raise RuntimeError(f"partitions {sorted(pending)} did not reach their end in 120 s")
    finally:
        consumer.close()
    return ids


def job_facts(job_id: str) -> dict[str, Any]:
    """What the Flink REST API says about the job after the run (read-only)."""
    facts: dict[str, Any] = {}
    try:
        facts["state"] = rest(f"/jobs/{job_id}")["state"]
    except Exception as exc:  # noqa: BLE001
        facts["state"] = f"unreadable: {exc}"
    try:
        entries = rest(f"/jobs/{job_id}/exceptions")["exceptionHistory"]["entries"]
        facts["exceptions"] = [
            {"name": e.get("exceptionName"), "text": (e.get("stacktrace") or "")[:300]}
            for e in entries[:5]
        ]
        facts["exception_count"] = len(entries)
    except Exception as exc:  # noqa: BLE001
        facts["exceptions"] = f"unreadable: {exc}"
    try:
        counts = rest(f"/jobs/{job_id}/checkpoints")["counts"]
        facts["checkpoints"] = {k: counts[k] for k in ("completed", "failed", "restored", "total")}
    except Exception as exc:  # noqa: BLE001
        facts["checkpoints"] = f"unreadable: {exc}"
    return facts


def one_run(
    mode: str, index: int, jar: Path, args: argparse.Namespace, rng: random.Random
) -> dict[str, Any]:
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    from stream.settings import BROKERS, CLIENT_CONFIG

    prefix = f"m04eos{int(time.time())}{mode}{index}"
    topic_in, topic_out = f"{prefix}.in", f"{prefix}.out"
    admin = AdminClient({"bootstrap.servers": BROKERS, **CLIENT_CONFIG})
    for future in admin.create_topics(
        [
            NewTopic(t, num_partitions=PARTITIONS, replication_factor=1)
            for t in (topic_in, topic_out)
        ]
    ).values():
        future.result(timeout=30)
    kill_at = rng.uniform(args.kill_min_s, args.kill_max_s)
    total = int(args.rate * args.duration_s)
    run: dict[str, Any] = {
        "mode": mode,
        "index": index,
        "scratch_prefix": prefix,
        "ids_produced": total,
        "kill_at_s_after_first_record": round(kill_at, 3),
    }
    job_id = None
    monitor = None
    try:
        sh("docker", "cp", str(jar), f"{JM}:{JAR_IN_CONTAINER}")
        out = sh(
            "docker", "exec", JM, "flink", "run", "-d", "-c", MAIN_CLASS, JAR_IN_CONTAINER,
            "--bootstrap", INTERNAL_BROKERS, "--in", topic_in, "--out", topic_out,
            "--mode", mode, "--checkpoint-ms", str(args.checkpoint_ms), "--prefix", prefix,
        )  # fmt: skip
        match = re.search(r"JobID ([0-9a-f]{32})", out)
        if not match:
            raise RuntimeError(f"no JobID in flink run output: {out[-500:]}")
        job_id = match.group(1)
        run["job_id"] = job_id
        if wait_for(lambda: rest(f"/jobs/{job_id}")["state"] == "RUNNING", 60) is None:
            raise RuntimeError("job did not reach RUNNING in 60 s")

        monitor = Monitor(BROKERS, topic_out, PARTITIONS)
        monitor.start()
        producer = Producer({"bootstrap.servers": BROKERS, **CLIENT_CONFIG, "linger.ms": 5})
        events: dict[str, float] = {}
        ids_before_kill = tm_ids()

        def restart_tm() -> None:
            time.sleep(args.restart_delay_s)
            sh("docker", "start", TM)
            events["tm_started"] = time.time()

        start = time.time()
        killed = False
        for i in range(total):
            due = start + i / args.rate
            while time.time() < due:
                time.sleep(0.001)
            producer.produce(topic_in, key=str(i).encode(), value=str(i).encode())
            if i % 500 == 0:
                producer.poll(0)
            if not killed and time.time() - start >= kill_at:
                events["kill"] = time.time()
                sh("docker", "kill", TM)
                threading.Thread(target=restart_tm, daemon=True).start()
                killed = True
        producer.flush(60)
        events["produced_done"] = time.time()
        if not killed:
            raise RuntimeError("the producer finished before the kill time: lower --kill-max-s")

        # Wait for the TaskManager, then for every id to be visible, then a few more checkpoints
        # for any late duplicate commit.
        # a NEW TaskManager id (the killed one can stay listed until the heartbeat times out)
        registered = wait_for(
            lambda: "tm_started" in events and bool(tm_ids() - ids_before_kill), 120
        )
        run["tm_reregistered_s_after_kill"] = (
            None if registered is None else round(time.time() - events["kill"], 3)
        )
        deadline = time.time() + args.settle_timeout_s
        while time.time() < deadline and len(set(monitor.ids)) < total:
            time.sleep(1)
        time.sleep(3 * args.checkpoint_ms / 1000 + 2)
        monitor.stop_event.set()
        monitor.join(10)

        kill_ts = events["kill"]
        before = [n for t, n in monitor.timeline if t <= kill_ts]
        at_kill = before[-1] if before else 0
        after = [t for t, n in monitor.timeline if t > kill_ts and n > at_kill]
        run["first_new_visible_record_s_after_kill"] = (
            round(after[0] - kill_ts, 3) if after else None
        )
        run["records_visible_at_kill"] = at_kill
        run["docker_start_s_after_kill"] = round(events["tm_started"] - kill_ts, 3)
        run["job"] = job_facts(job_id)

        committed = read_all(BROKERS, topic_out, PARTITIONS, "read_committed")
        uncommitted = read_all(BROKERS, topic_out, PARTITIONS, "read_uncommitted")
        run["read_committed"] = exactly_once_report(range(total), committed)
        run["read_uncommitted"] = exactly_once_report(range(total), uncommitted)
        return run
    finally:
        if monitor is not None:
            monitor.stop_event.set()
        if job_id is not None:
            try:
                sh("docker", "exec", JM, "flink", "cancel", job_id)
                wait_for(lambda: rest(f"/jobs/{job_id}")["state"] in {"CANCELED", "FAILED"}, 60)
            except Exception as exc:  # noqa: BLE001 - report, do not hide the run's own error
                run["cancel_error"] = str(exc)[:300]
        for future in admin.delete_topics([topic_in, topic_out]).values():
            try:
                future.result(timeout=30)
            except Exception:  # noqa: BLE001
                pass
        if taskmanagers() < 1:
            sh("docker", "start", TM)
            wait_for(lambda: taskmanagers() >= 1, 120)


def redpanda_settings() -> dict[str, str]:
    keys = ["enable_transactions", "enable_idempotence", "transaction_max_timeout_ms"]
    return {
        k: sh(
            "docker", "exec", "stream-aml-redpanda-1", "rpk", "cluster", "config", "get", k
        ).strip()
        for k in keys
    }


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--runs", default="eos,eos,eos,alo", help="comma list of eos|alo")
    parser.add_argument("--rate", type=float, default=2000.0, help="ids per second")
    parser.add_argument("--duration-s", type=float, default=60.0)
    parser.add_argument("--kill-min-s", type=float, default=12.0)
    parser.add_argument("--kill-max-s", type=float, default=40.0)
    parser.add_argument("--restart-delay-s", type=float, default=3.0)
    parser.add_argument("--checkpoint-ms", type=int, default=5000)
    parser.add_argument("--settle-timeout-s", type=float, default=240.0)
    parser.add_argument("--seed", type=int, default=4)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)

    running = [j for j in rest("/jobs/overview")["jobs"] if j["state"] in {"RUNNING", "RESTARTING"}]
    if running:
        parser.error(f"the Flink cluster already runs {len(running)} job(s); stop them first")
    jar = build_jar(common.ROOT)
    rng = random.Random(args.seed)
    runs = []
    counters: dict[str, int] = {}
    for mode in args.runs.split(","):
        counters[mode] = counters.get(mode, 0) + 1
        runs.append(one_run(mode, counters[mode], jar, args, rng))
    doc = {
        "config": {
            "ids_per_second": args.rate,
            "duration_s": args.duration_s,
            "checkpoint_ms": args.checkpoint_ms,
            "kill_window_s": [args.kill_min_s, args.kill_max_s],
            "restart_delay_s": args.restart_delay_s,
            "seed": args.seed,
            "parallelism": 4,
            "partitions_in_out": PARTITIONS,
            "flink_image": "flink:1.20.5-java17",
            "kafka_connector": "3.4.0-1.20",
            "jar_sha256": hashlib.sha256(jar.read_bytes()).hexdigest(),
            "redpanda": redpanda_settings(),
            "how_the_tm_is_killed": "docker kill, then docker start after restart_delay_s",
        },
        "runs": runs,
        **common.provenance(),
    }
    out = args.out or common.ROOT / "results" / "M04" / "hi_small" / "preflight_eos.json"
    common.write_json(out, doc)
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
