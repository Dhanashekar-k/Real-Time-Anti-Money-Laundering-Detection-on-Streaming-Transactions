"""Pieces of a REAL-TIME local pipeline run: connectors and replayer running while the job runs.

`ops/scratch.ingest_range` fills a topic and waits (the bounded path of D18). The local bench and
the latency matrix (M04 `local_bench.json`, M05 T5) need the opposite: an unbounded Flink job
reading `tx.canonical` while the replayer and both connectors feed it at a chosen pace, so what is
measured is the pipeline's behaviour under load, not a drain.

Everything here uses a topic prefix, so a run cannot touch the real topics.
"""

from __future__ import annotations

import subprocess
import sys
import time
import urllib.parse
from pathlib import Path

from ops import flink_job, scratch

ROOT = Path(__file__).resolve().parents[1]
JOIN_WAIT_S = 6  # both connectors join their groups before the first record


def high_watermark_total(topic: str, brokers: str) -> int:
    """The sum of the partitions' high offsets: messages written so far.

    Not for transactional topics: their commit markers take offsets too."""
    from confluent_kafka import Consumer, TopicPartition

    from stream.settings import CLIENT_CONFIG

    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            **CLIENT_CONFIG,
            "group.id": f"rt-hw-{time.time_ns()}",
            "enable.auto.commit": False,
        }
    )
    try:
        parts = consumer.list_topics(topic, timeout=30).topics[topic].partitions
        total = 0
        for p in parts:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=30)
            total += high - low
        return total
    finally:
        consumer.close()


def start_connectors(prefix: str, scratch_dir: Path, banks: tuple[str, ...] = ("A", "B")):
    """Both connectors as host processes that keep running until `stop_processes`."""
    scratch_dir.mkdir(parents=True, exist_ok=True)
    procs = {}
    for bank in banks:
        procs[bank] = subprocess.Popen(
            [
                sys.executable, "-m", "stream.connectors.run", "--bank", bank,
                "--topic-prefix", prefix, "--group", f"{prefix}rt-{bank.lower()}",
                "--idle-exit", "0",
                "--summary", str(scratch_dir / f"connector_{bank}.json"),
            ],  # fmt: skip
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True,
        )  # fmt: skip
    time.sleep(JOIN_WAIT_S)
    for bank, proc in procs.items():
        if proc.poll() is not None:
            stop_processes(procs)  # do not leave the other one running
            raise RuntimeError(f"connector {bank} exited {proc.returncode} at start")
    return procs


def start_replayer(
    prefix: str,
    first_day: str,
    last_day: str,
    pacing: str,
    scratch_dir: Path,
    run: str = "rt",
    max_messages: int | None = None,
    owners: int = 2,
) -> subprocess.Popen:
    scratch_dir.mkdir(parents=True, exist_ok=True)
    return subprocess.Popen(
        [
            sys.executable, "-m", "stream.replayer.replayer", "--ds", "hi_small",
            "--from", first_day, "--to", last_day, *scratch.pace_args(pacing),
            "--topic-prefix", prefix, "--run", run, "--out-dir", str(scratch_dir),
            *(["--max-messages", str(max_messages)] if max_messages else []),
            *(["--owners", str(owners)] if owners != 2 else []),
        ],  # fmt: skip
        cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, text=True,
    )  # fmt: skip


def stop_processes(procs: dict[str, subprocess.Popen] | list[subprocess.Popen]) -> None:
    items = list(procs.values()) if isinstance(procs, dict) else list(procs)
    for p in items:
        if p.poll() is None:
            p.terminate()
    for p in items:
        try:
            p.wait(timeout=20)
        except subprocess.TimeoutExpired:
            p.kill()


def cancel_job(job_id: str) -> None:
    subprocess.run(
        ["docker", "exec", flink_job.JM, "flink", "cancel", job_id],
        check=True, capture_output=True, text=True, timeout=120,
    )  # fmt: skip


def source_records(job_id: str, rest=flink_job._rest) -> int | None:
    """Records the Kafka source has emitted so far: `numRecordsOut` summed over the first vertex.

    The first vertex of the job is the source chained with its watermark assigner. Returns None if
    the metric is not exposed (never 0 for a metric that could not be read).
    """
    vertices = rest(f"/jobs/{job_id}")["vertices"]
    if not vertices:
        return None
    vid = vertices[0]["id"]
    available = {m["id"] for m in rest(f"/jobs/{job_id}/vertices/{vid}/subtasks/metrics")}
    if "numRecordsOut" not in available:
        return None
    got = rest(
        f"/jobs/{job_id}/vertices/{vid}/subtasks/metrics?get="
        f"{urllib.parse.quote('numRecordsOut', safe='')}&agg=sum"
    )
    return int(got[0]["sum"]) if got and "sum" in got[0] else None


def job_state(job_id: str, rest=flink_job._rest) -> str:
    return str(rest(f"/jobs/{job_id}")["state"])


def committed_total(topic: str, group: str, brokers: str) -> int | None:
    """The sum over partitions of `group`'s committed offsets, or None if it has none yet.

    The Flink source commits on checkpoint completion, so this trails the real position by up to one
    checkpoint interval of data; a constant offset, which does not change the slope of a backlog.
    It reads the group's offsets without joining it.
    """
    from confluent_kafka import Consumer, TopicPartition

    from stream.settings import CLIENT_CONFIG

    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            **CLIENT_CONFIG,
            "group.id": group,
            "enable.auto.commit": False,
        }
    )
    try:
        parts = sorted(consumer.list_topics(topic, timeout=30).topics[topic].partitions)
        got = consumer.committed([TopicPartition(topic, p) for p in parts], timeout=30)
        offsets = [tp.offset for tp in got]
        if all(o < 0 for o in offsets):
            return None
        return sum(max(o, 0) for o in offsets)
    finally:
        consumer.close()


def sample_row(job_id: str, prefix: str, brokers: str, t0: float, group: str | None = None) -> dict:
    """One sample: seconds since t0, messages on tx.canonical, what the job has read so far.

    `source` is the REST counter of the Kafka source (None while the job exposes nothing);
    `committed` is the sum of the consumer group's committed offsets (needs `group`).
    """
    topic = f"{prefix}tx.canonical"
    return {
        "t": round(time.monotonic() - t0, 3),
        "canonical": high_watermark_total(topic, brokers),
        "source": source_records(job_id),
        "committed": committed_total(topic, group, brokers) if group else None,
    }
