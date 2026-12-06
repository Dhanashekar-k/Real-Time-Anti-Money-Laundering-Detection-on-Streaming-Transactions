"""Scratch topics and the replay-to-`tx.canonical` step shared by the parity and restart runs (M04).

Every run gets topics with its own prefix (D54), fills `<prefix>tx.canonical` through the real
replayer and the two real connectors (as host processes: the compose connectors must be stopped),
and deletes the topics afterwards unless asked to keep them. Pacing is a plain string so a results
file can name it: `asap`, `rate:60000` (TOTAL messages per second over both banks, the replayer's
`--rate`) or `speedup:1440`.

Since D57 every partition of `tx.canonical` holds one bank, so any pacing gives event-time-monotone
partitions (measured: results/M04/hi_small/skew_after_repartition.json), `asap` included.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RAW_PARTITIONS = 6
CANONICAL_PARTITIONS = 12
CONNECTOR_IDLE_EXIT_S = 30


def input_topics(prefix: str, banks: tuple[str, ...] = ("A", "B")) -> dict[str, int]:
    """The scratch input topics. Two banks (A, B) is the layout of every M04 to M08 harness; three
    adds `bank_c.raw` and grows `tx.canonical` to the end of C's range (M14, D57)."""
    topics = {f"{prefix}bank_{bank.lower()}.raw": RAW_PARTITIONS for bank in banks}
    return {
        **topics,
        f"{prefix}tx.canonical": canonical_partitions(banks),
        f"{prefix}tx.dlq": 1,
    }


def canonical_partitions(banks: tuple[str, ...] = ("A", "B")) -> int:
    """12 for A and B; 18 once bank C's range (12 to 17) is in."""
    from stream import banks as registry_mod

    reg = registry_mod.load()
    return max(CANONICAL_PARTITIONS, *(reg.banks[b].canonical_end for b in banks))


def output_topics(prefix: str) -> dict[str, int]:
    return {f"{prefix}tx.features": CANONICAL_PARTITIONS, f"{prefix}tx.late": 1}


def pace_args(pacing: str) -> list[str]:
    """`asap` | `rate:N` | `speedup:S` -> the replayer's arguments."""
    if pacing == "asap":
        return ["--asap"]
    kind, _, number = pacing.partition(":")
    flag = {"rate": "--rate", "speedup": "--speedup"}.get(kind)
    try:
        value = float(number)
    except ValueError:
        value = 0.0
    if flag is None or value <= 0:
        raise ValueError(f"bad pacing {pacing!r}: use asap, rate:60000 or speedup:1440")
    return [flag, number]


def create_topics(
    topics: dict[str, int], brokers: str, config: dict[str, str] | None = None
) -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    from stream.settings import CLIENT_CONFIG

    admin = AdminClient({"bootstrap.servers": brokers, **CLIENT_CONFIG})
    futures = admin.create_topics(
        [
            NewTopic(t, num_partitions=n, replication_factor=1, config=config or {})
            for t, n in topics.items()
        ]
    )
    for future in futures.values():
        future.result(timeout=30)


def delete_topics(topics: Sequence[str], brokers: str) -> None:
    from confluent_kafka.admin import AdminClient

    from stream.settings import CLIENT_CONFIG

    admin = AdminClient({"bootstrap.servers": brokers, **CLIENT_CONFIG})
    for future in admin.delete_topics(list(topics)).values():
        try:
            future.result(timeout=30)
        except Exception:  # noqa: BLE001 - cleanup must not hide the run's own failure
            pass


def count_committed(topic: str, brokers: str) -> int:
    """Messages of `topic` a `read_committed` consumer sees (read to the end of each partition)."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

    from stream.settings import CLIENT_CONFIG

    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            **CLIENT_CONFIG,
            "group.id": f"m04-count-{topic}-{time.time_ns()}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "isolation.level": "read_committed",
            "auto.offset.reset": "earliest",
        }
    )
    parts = sorted(consumer.list_topics(topic, timeout=30).topics[topic].partitions)
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])
    pending, n = set(parts), 0
    try:
        while pending:
            for msg in consumer.consume(5000, 1.0):
                error = msg.error()
                if error is None:
                    n += 1
                elif error.code() == KafkaError._PARTITION_EOF:
                    pending.discard(msg.partition())
                else:
                    raise RuntimeError(str(error))
    finally:
        consumer.close()
    return n


def ingest_range(
    prefix: str, first_day: str, last_day: str, pacing: str, scratch_dir: Path
) -> dict[str, Any]:
    """Replay [first_day, last_day) into `<prefix>bank_*.raw`; run both connectors until idle.

    Needs the topics of `input_topics(prefix)` and no compose connector running. Returns the
    replayer's and the connectors' own summaries (counts and seconds).
    """
    scratch_dir.mkdir(parents=True, exist_ok=True)
    connectors = {}
    for bank in ("A", "B"):
        connectors[bank] = subprocess.Popen(
            [
                sys.executable, "-m", "stream.connectors.run", "--bank", bank,
                "--topic-prefix", prefix, "--group", f"{prefix}ingest-{bank.lower()}",
                "--idle-exit", str(CONNECTOR_IDLE_EXIT_S),
                "--summary", str(scratch_dir / f"connector_{bank}.json"),
            ],  # fmt: skip
            cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )  # fmt: skip
    time.sleep(6)  # both join their consumer groups before the first record
    started = time.time()
    subprocess.run(
        [
            sys.executable, "-m", "stream.replayer.replayer", "--ds", "hi_small",
            "--from", first_day, "--to", last_day, *pace_args(pacing),
            "--topic-prefix", prefix, "--run", "ingest", "--out-dir", str(scratch_dir),
        ],  # fmt: skip
        cwd=ROOT, check=True, capture_output=True, text=True, timeout=7200,
    )  # fmt: skip
    replay_seconds = time.time() - started
    for bank, proc in connectors.items():
        out, _ = proc.communicate(timeout=7200)
        if proc.returncode != 0:
            raise RuntimeError(f"connector {bank} exited {proc.returncode}: {out[-1500:]}")
    replay = json.loads((scratch_dir / "replay_ingest.json").read_text())
    return {
        "pacing": pacing,
        "range": {"from": first_day, "to": last_day},
        "replay": {
            k: replay[k]
            for k in (
                "messages",
                "total_messages",
                "duration_seconds",
                "achieved_messages_per_second",
            )
        },
        "replayer_wall_seconds": round(replay_seconds, 3),
        "connectors": {
            b: {
                k: json.loads((scratch_dir / f"connector_{b}.json").read_text())[k]
                for k in ("records_in", "records_out", "dlq", "seconds")
            }
            for b in connectors
        },
        "seconds_until_connectors_idle": round(time.time() - started, 3),
        "connector_idle_exit_s_included": CONNECTOR_IDLE_EXIT_S,
    }
