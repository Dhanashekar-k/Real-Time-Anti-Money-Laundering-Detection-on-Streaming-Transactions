"""What the kind rehearsal and the EKS session report share (M09): the local reference to compare
with, the count arithmetic, the in-cluster readers and the "drained" wait.

Nothing here knows which cluster it talks to: every reader takes `kubectl`, a function with the
signature of `subprocess.run` minus the command's first word (`kubectl("exec", "-n", ...,
capture_output=True, text=True)`), so ops/kind_rehearsal.py passes its kind-only wrapper,
ops/cloud_report.py a wrapper for the EKS kubeconfig, and the tests a fake.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
REFERENCE = ROOT / "results" / "M05" / "hi_small" / "idempotency.json"
REFERENCE_OWNERS3 = ROOT / "results" / "M14" / "hi_small" / "local_reference_owners3.json"
# The slice both reports replay: the local run's (results/M05/hi_small/idempotency.json) first
# 120,000 messages from 2022-09-05 at 3,000 msg/s.
SLICE = {"from": "2022-09-05", "max_messages": 120000, "rate": 3000, "dataset": "hi_small"}


def reference_path() -> Path:
    """The local record to compare with: the two-bank M05 run, or (with three registered banks)
    the three-bank run of `python -m eval.m14_local_reference`, same slice, same shape."""
    from stream import banks

    return REFERENCE_OWNERS3 if len(banks.load().banks) > 2 else REFERENCE


def result_path(name: str) -> Path:
    """Where a report is written: Session A's two-bank records stay in results/M09 (never
    overwritten); with three registered banks the M14 ones go to results/M14."""
    from stream import banks

    folder = "M14" if len(banks.load().banks) > 2 else "M09"
    return ROOT / "results" / folder / name


def reference_label(path: Path) -> str:
    key = "pipeline.after_1 and drain_1"
    return f"{path.relative_to(ROOT)}, {key}"


def session_a_sets() -> list[str]:
    """`make cloud-replay SETS=...` for the slice: one Job for both banks (`combined`), the Glue
    catalog the chart defaults to on EKS. The kind rehearsal adds its local catalog on top."""
    return [
        f"dataset={SLICE['dataset']}",
        "combined=true",
        f"maxMessages={SLICE['max_messages']}",
        f"from={SLICE['from']}",
        "pacing.mode=rate",
        f"pacing.value={SLICE['rate']}",
    ]


Kubectl = Callable[..., Any]  # (*args, **subprocess_kwargs) -> CompletedProcess


class NotDrained(RuntimeError):
    def __init__(self, message: str, state: Mapping[str, Any]) -> None:
        super().__init__(message)
        self.state = dict(state)


def text_of(proc: Any) -> str:
    return proc.stdout if isinstance(proc.stdout, str) else proc.stdout.decode()


# --- the local reference and the comparison ------------------------------------------------------


def sum_offsets(output: str) -> int:
    """`kafka-get-offsets.sh` prints `topic:partition:offset` per partition."""
    total = 0
    for line in output.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[2].isdigit():
            total += int(parts[2])
    return total


def expected_counts(reference: Mapping[str, Any]) -> dict[str, int | None]:
    """The local run's record: `pipeline.after_1` (rows in Postgres) and `pipeline.drain_1`."""
    after, drain = reference["pipeline"]["after_1"], reference["pipeline"]["drain_1"]
    return {
        "canonical": int(drain["canonical"]),
        # tx.features is never compared: a local run's figure is a sum of END offsets, which
        # includes the transaction control records, and how many of those there are depends on the
        # checkpoint cadence (768 locally at 5 s, 52 on kind in M14). None = "no local figure".
        # What is checked instead is that its committed data records equal the scores (the record).
        "features": None,
        "scores": int(drain["scores"]),
        "alerts": int(after["alerts"]),
        "cases": int(after["cases"]),
        "case_jobs": int(after["case_jobs"]),
        "audit_log": int(after["audit_log"]),
    }


def compare(expected: Mapping[str, int | None], got: Mapping[str, int | None]) -> dict[str, Any]:
    """Row by row. A count without a local figure is listed (`equal` null) and cannot pass or fail
    the run; every other count that differs, or is missing, fails it."""
    rows = {}
    for key, want in expected.items():
        have = got.get(key)
        rows[key] = {"expected": want, "got": have, "equal": None if want is None else have == want}
    judged = [r["equal"] for r in rows.values() if r["equal"] is not None]
    return {"rows": rows, "all_equal": bool(judged) and all(judged)}


# --- in-cluster readers ---

BROKER_EXEC = ("exec", "-n", "kafka", "aml-dual-0", "-c", "kafka", "--")


def topic_total(kubectl: Kubectl, topic: str) -> int:
    """Sum of a topic's end offsets (data records plus transaction control records)."""
    out = kubectl(
        *BROKER_EXEC, "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "localhost:9092",
        "--topic", topic, capture_output=True, text=True,
    )  # fmt: skip
    return sum_offsets(text_of(out))


COUNT_SCRIPT = """
import os, time, uuid
from confluent_kafka import Consumer, TopicPartition
topic = os.environ["COUNT_TOPIC"]
cfg = {"bootstrap.servers": os.environ["AML_KAFKA_BROKERS"]}
cfg["group.id"] = "count-" + uuid.uuid4().hex
cfg.update({"isolation.level": "read_committed", "enable.auto.commit": False})
cfg.update({"enable.partition.eof": True, "auto.offset.reset": "earliest"})
c = Consumer(cfg)
parts = sorted(c.list_topics(topic, timeout=20).topics[topic].partitions)
wm = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=20) for p in parts}
c.assign([TopicPartition(topic, p, wm[p][0]) for p in parts])
n, keys, done, t0 = 0, set(), set(), time.time()
while len(done) < len(parts) and time.time() - t0 < 180:
    m = c.poll(2)
    if m is None:
        continue
    if m.error():
        if m.error().code() == -191:
            done.add(m.partition())
        continue
    n += 1
    keys.add(m.key())
print(n, len(keys), sum(hi for lo, hi in wm.values()), sum(lo for lo, hi in wm.values()))
"""


def parse_committed(output: str) -> dict[str, int]:
    """The last line of COUNT_SCRIPT: committed records, distinct keys, end and start offsets;
    end - start - records = the transactions' control records."""
    records, keys, end, start = (int(x) for x in output.strip().splitlines()[-1].split())
    return {
        "records": records, "distinct_keys": keys, "end_offsets": end, "start_offsets": start,
        "control_records": end - start - records,
    }  # fmt: skip


def committed_counts(kubectl: Kubectl, topic: str) -> dict[str, int]:
    """Committed data records of a topic, read inside the cluster (the broker's DNS is internal),
    next to its end and start offsets."""
    out = kubectl(
        "exec", "-n", "aml", "deploy/scorer", "--", "env", f"COUNT_TOPIC={topic}",
        "python", "-c", COUNT_SCRIPT, capture_output=True, text=True,
    )  # fmt: skip
    return parse_committed(text_of(out))


PG_COUNTS_SQL = (
    "SELECT (SELECT count(*) FROM alerts), (SELECT count(*) FROM cases), "
    "(SELECT count(*) FROM case_jobs), (SELECT count(*) FROM audit_log)"
)
PG_KEYS = ("alerts", "cases", "case_jobs", "audit_log")


def pg_counts(kubectl: Kubectl) -> dict[str, int]:
    """Row counts of the alert service's tables in the in-cluster Postgres."""
    out = kubectl(
        "exec", "-n", "aml", "postgres-0", "--", "psql", "-U", "postgres", "-d", "aml",
        "-At", "-F", ",", "-c", PG_COUNTS_SQL, capture_output=True, text=True,
    )  # fmt: skip
    values = [int(x) for x in text_of(out).strip().split(",")]
    return dict(zip(PG_KEYS, values, strict=True))


def parse_consumer_groups(output: str) -> dict[str, dict[str, int]]:
    """`kafka-consumer-groups.sh --describe --all-groups`: lag per group and topic (the sum over
    partitions). Rows without a lag figure (`-`) and the headers are skipped."""
    lag: dict[str, dict[str, int]] = {}
    for line in output.splitlines():
        p = line.split()
        if len(p) >= 6 and p[2].isdigit() and p[5].isdigit():
            lag.setdefault(p[0], {}).setdefault(p[1], 0)
            lag[p[0]][p[1]] += int(p[5])
    return lag


def consumer_lag(kubectl: Kubectl) -> dict[str, dict[str, int]]:
    out = kubectl(
        *BROKER_EXEC, "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", "localhost:9092", "--describe", "--all-groups",
        capture_output=True, text=True,
    )  # fmt: skip
    return parse_consumer_groups(text_of(out))


# --- drained ---


def drained_definition(
    watched: str, *, quiet_s: int, poll_s: int, timeout_s: int, extra: str = ""
) -> str:
    """The sentence the run prints and records. `watched` names what is sampled."""
    return (
        f"drained = {extra}for {quiet_s} consecutive seconds (sampled every {poll_s} s) nothing "
        f"moved in: {watched}. Gives up after {timeout_s} s: then the run is NOT drained."
    )


def wait_drained(
    sample: Callable[[], Mapping[str, Any]],
    *,
    ready: Callable[[], bool] = lambda: True,
    quiet_s: int = 60,
    timeout_s: int = 1200,
    poll_s: int = 10,
    clock: Callable[[], float] = time.time,
    sleep: Callable[[float], None] = time.sleep,
    say: Callable[..., None] = print,
) -> dict[str, Any]:
    """Until `ready()` holds and `sample()` has not changed for `quiet_s` seconds. Returns the
    settled state, the seconds waited and the number of samples; raises NotDrained at the
    deadline. Time spent while `ready()` is false never counts towards the quiet period."""
    t0 = clock()
    deadline, last, since, n = t0 + timeout_s, None, t0, 0
    while True:
        now = dict(sample())
        n += 1
        if not ready() or now != last:
            last, since = now, clock()
        elif clock() - since >= quiet_s:
            return {"state": now, "waited_s": round(clock() - t0), "samples": n}
        if clock() > deadline:
            raise NotDrained(f"still moving or not ready after {timeout_s}s: {now}", now)
        say("sample", now, flush=True)
        sleep(poll_s)
