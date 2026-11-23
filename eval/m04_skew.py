"""M04 preflight P1(a): event-time skew inside each `tx.canonical` partition.

    uv run python -m eval.m04_skew --ds hi_small                 # all four pacings
    uv run python -m eval.m04_skew --pacing rate60k              # one of them (names below)

Writes results/M04/<ds>/preflight_skew.json. Needs `make up` and the SSD, and the compose
connectors must NOT be running (this script starts its own two connector processes per pacing).

Why this exists. The Flink job sorts each account's legs at the watermark, and the watermark of a
Kafka source partition is `max event time seen in that partition - OOO - 1`. A record that arrives
behind a later one is "late" when it is more than OOO behind the maximum. Two connectors write into
the same 12 partitions; if one drains faster the partitions hold records far out of event-time
order, and no practical OOO bound fixes that. This script measures how far.

For every `tx.canonical` partition, records in offset order, it reports:
  - the bank composition (single-bank vs mixed partitions) and the message count per bank;
  - inversions: records whose event time is below the running maximum, with the largest lag, the
    p99 lag and the number that would be late at OOO = 0 s, 2 min, 10 min and 1 h;
  - the same inversions split by bank pair (X_after_Y = a record of bank X arriving after bank Y
    had already shown a later event time): A_after_A and B_after_B are within-bank, A_after_B and
    B_after_A are cross-bank;
  - the largest backwards step between consecutive records (the weaker, simpler measure).
Per pacing it also reports, per bank and per event hour, the replayer's emission rate, the
connector's production rate and the connector lag (connector_ts_ms - replay_emit_ts_ms), so the
skew can be tied to saturation. It reads only event_ts_ms, bank_id and the two timestamps: no label
column exists in the canonical schema (CLAUDE.md rule 2).
"""

from __future__ import annotations

import argparse
import io
import json
import math
import os
import platform
import subprocess
import sys
import time
from array import array
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

THRESHOLDS_MS = (0, 120_000, 600_000, 3_600_000)
HOUR_MS = 3_600_000
PAIRS = ("A_after_A", "B_after_B", "A_after_B", "B_after_A")  # within-bank, then cross-bank


def percentile_nearest_rank(values: Sequence[int | float], q: float) -> int | float | None:
    """Nearest-rank percentile (ceil(q*n)-th smallest); None for no values."""
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, math.ceil(q * len(ordered) - 1e-9))
    return ordered[min(rank, len(ordered)) - 1]


class _Acc:
    """Running totals for one partition, or a merge of several."""

    def __init__(self) -> None:
        self.messages = 0
        self.by_bank: Counter[str] = Counter()
        self.max_step = 0
        self.lags: list[int] = []
        self.late = dict.fromkeys(THRESHOLDS_MS, 0)
        self.pair_lags: dict[str, list[int]] = defaultdict(list)

    def merge(self, other: _Acc) -> None:
        self.messages += other.messages
        self.by_bank.update(other.by_bank)
        self.max_step = max(self.max_step, other.max_step)
        self.lags.extend(other.lags)
        for t, n in other.late.items():
            self.late[t] += n
        for pair, lags in other.pair_lags.items():
            self.pair_lags[pair].extend(lags)

    def stats(self) -> dict[str, Any]:
        banks = [b for b, n in self.by_bank.items() if n]
        composition = "empty" if not banks else f"single:{banks[0]}" if len(banks) == 1 else "mixed"
        return {
            "messages": self.messages,
            "by_bank": dict(self.by_bank),
            "composition": composition,
            "inversions": len(self.lags),
            "max_lag_ms": max(self.lags, default=0),
            "p99_lag_ms": percentile_nearest_rank(self.lags, 0.99),
            "max_backward_step_ms": self.max_step,
            "late_at_ooo_ms": {str(t): n for t, n in self.late.items()},
            "by_pair": {
                pair: {
                    "count": len(lags),
                    "max_lag_ms": max(lags),
                    "p99_lag_ms": percentile_nearest_rank(lags, 0.99),
                }
                for pair, lags in sorted(self.pair_lags.items())
            },
        }


def _scan(records: Iterable[tuple[int, str]]) -> _Acc:
    """Records are (event_ts_ms, bank) in offset order."""
    acc = _Acc()
    running_max: int | None = None
    max_bank = ""
    previous: int | None = None
    for ts, bank in records:
        acc.messages += 1
        acc.by_bank[bank] += 1
        if previous is not None and ts < previous:
            acc.max_step = max(acc.max_step, previous - ts)
        previous = ts
        if running_max is None or ts > running_max:
            running_max, max_bank = ts, bank
            continue
        lag = running_max - ts
        for t in THRESHOLDS_MS:
            if lag > t:  # Flink: late when ts <= max - OOO - 1, i.e. max - ts > OOO
                acc.late[t] += 1
        if lag > 0:
            acc.lags.append(lag)
            acc.pair_lags[f"{bank}_after_{max_bank}"].append(lag)
    return acc


def skew_stats(records: Iterable[tuple[int, str]]) -> dict[str, Any]:
    """The statistic for one partition (see the module docstring)."""
    return _scan(records).stats()


def skew_over_partitions(
    partitions: Mapping[int, Iterable[tuple[int, str]]],
) -> dict[str, Any]:
    """Per-partition statistics, the single-bank/mixed split and an overall merge."""
    per = {p: _scan(records) for p, records in partitions.items()}
    overall = _Acc()
    for acc in per.values():
        overall.merge(acc)
    stats = {str(p): acc.stats() for p, acc in sorted(per.items())}
    kinds = Counter(
        "single_bank"
        if s["composition"].startswith("single")
        else s["composition"]  # "mixed" or "empty"
        for s in stats.values()
    )
    return {
        "partitions": stats,
        "composition_counts": {
            "single_bank": kinds["single_bank"],
            "mixed": kinds["mixed"],
            "empty": kinds["empty"],
        },
        "overall": overall.stats(),
    }


def lag_by_event_hour(
    rows: Iterable[tuple[int, str, int | None, int]], origin_ms: int = 0
) -> dict[str, dict[str, dict[str, Any]]]:
    """Per bank and event hour: message count, replay and connector rates, connector lag.

    rows are (event_ts_ms, bank, replay_emit_ts_ms or None, connector_ts_ms). A rate is the number
    of messages divided by the wall-clock span of the hour's first to last timestamp; None when the
    span is zero. Connector lag is connector_ts_ms - replay_emit_ts_ms (rows without an emit time
    are left out of it).
    """
    # compact per-group arrays (the full-range run has 5 million rows)
    groups: dict[tuple[str, int], tuple[array, array, array]] = {}
    for ts, bank, emit, conn in rows:
        group = groups.setdefault(
            (bank, (ts - origin_ms) // HOUR_MS), (array("q"), array("q"), array("q"))
        )
        group[1].append(conn)
        if emit is not None:
            group[0].append(emit)
            group[2].append(conn - emit)
    out: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    for (bank, hour), (emits, conns, lags) in sorted(groups.items()):
        out[bank][str(hour)] = {
            "messages": len(conns),
            "replay_msgs_per_s": _rate(emits),
            "connector_msgs_per_s": _rate(conns),
            "connector_lag_ms_p50": percentile_nearest_rank(lags, 0.5),
            "connector_lag_ms_max": max(lags, default=None),
        }
    return dict(out)


def _rate(stamps: Sequence[int]) -> float | None:
    if len(stamps) < 2:
        return None
    span_s = (max(stamps) - min(stamps)) / 1000
    return len(stamps) / span_s if span_s > 0 else None


# ---------------------------------------------------------------------------------------------
# The harness below needs Kafka, the registry, the SSD and the two connector processes.
# ---------------------------------------------------------------------------------------------

DAY_FROM, DAY_TO = "2022-09-01", "2022-09-02"
DAY1_START_MS = 1_661_990_400_000  # 2022-09-01T00:00:00Z (eda.json)
FULL_FROM, FULL_TO = "2022-09-01", "2022-09-19"  # all 18 days of HI-Small (eda.json per_day)
# name -> (replayer pacing arguments, first day, last day exclusive)
PACINGS: dict[str, tuple[list[str], str, str]] = {
    "asap": (["--asap"], DAY_FROM, DAY_TO),
    "speedup20000": (["--speedup", "20000"], DAY_FROM, DAY_TO),
    "speedup1440": (["--speedup", "1440"], DAY_FROM, DAY_TO),
    # --rate is the TOTAL msgs/s over both banks (one replayer stream)
    "rate60k": (["--rate", "60000"], DAY_FROM, DAY_TO),
    # the whole dataset, as a parity run would replay it (sparse tail days included)
    "rate60k_full": (["--rate", "60000"], FULL_FROM, FULL_TO),
}
BANK_CODES = {"A": 0, "B": 1, "C": 2}
BANK_NAMES = {v: k for k, v in BANK_CODES.items()}
RAW_PARTITIONS, CANONICAL_PARTITIONS = 6, 12
CONNECTOR_IDLE_EXIT_S = 30


def _swap() -> str:
    out = subprocess.run(["sysctl", "-n", "vm.swapusage"], capture_output=True, text=True)
    return out.stdout.strip()


def _running_containers() -> list[str]:
    out = subprocess.run(
        ["docker", "ps", "--format", "{{.Names}}"], capture_output=True, text=True, check=False
    )
    return sorted(out.stdout.split())


def read_canonical(topic: str, schema: Any) -> dict[int, dict[str, array]]:
    """Every record of `topic`, per partition in offset order, as compact arrays.

    Keys: ts (event_ts_ms), bank (0=A, 1=B, 2=C), emit (replay_emit_ts_ms, -1 if absent), conn.
    """
    import fastavro
    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

    from stream.settings import BROKERS, CLIENT_CONFIG

    consumer = Consumer(
        {
            "bootstrap.servers": BROKERS,
            **CLIENT_CONFIG,
            "group.id": f"m04-skew-{time.time_ns()}",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "auto.offset.reset": "earliest",
        }
    )
    out: dict[int, dict[str, array]] = {}
    try:
        parts = list(consumer.list_topics(topic, timeout=30).topics[topic].partitions)
        consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])
        pending = set(parts)
        for p in parts:
            out[p] = {"ts": array("q"), "bank": array("b"), "emit": array("q"), "conn": array("q")}
        while pending:
            for msg in consumer.consume(5000, 2.0):
                error = msg.error()
                if error is None:
                    raw = msg.value()
                    if raw[0] != 0:
                        raise RuntimeError("not Confluent-framed Avro")
                    rec = fastavro.schemaless_reader(io.BytesIO(raw[5:]), schema)
                    cols = out[msg.partition()]
                    cols["ts"].append(rec["event_ts_ms"])
                    cols["bank"].append(BANK_CODES[rec["bank_id"]])
                    cols["emit"].append(
                        -1 if rec["replay_emit_ts_ms"] is None else rec["replay_emit_ts_ms"]
                    )
                    cols["conn"].append(rec["connector_ts_ms"])
                elif error.code() == KafkaError._PARTITION_EOF:
                    pending.discard(msg.partition())
                else:
                    raise RuntimeError(str(error))
        return out
    finally:
        consumer.close()


def run_pacing(
    name: str, pace: list[str], first_day: str, last_day: str, root: Path
) -> dict[str, Any]:
    """Replay a day range into scratch topics with two live connectors; measure `tx.canonical`."""
    import fastavro
    from confluent_kafka.admin import AdminClient, NewTopic

    from stream.connectors import registry
    from stream.settings import BROKERS, CLIENT_CONFIG

    prefix = f"m04sk{int(time.time())}{name}."
    topics = {
        f"{prefix}bank_a.raw": RAW_PARTITIONS,
        f"{prefix}bank_b.raw": RAW_PARTITIONS,
        f"{prefix}tx.canonical": CANONICAL_PARTITIONS,
        f"{prefix}tx.dlq": 1,
    }
    admin = AdminClient({"bootstrap.servers": BROKERS, **CLIENT_CONFIG})
    for future in admin.create_topics(
        [NewTopic(t, num_partitions=n, replication_factor=1) for t, n in topics.items()]
    ).values():
        future.result(timeout=30)
    registry.register_canonical()
    schema = fastavro.parse_schema(json.loads(registry.SCHEMA_PATH.read_text()))
    scratch = root / "var" / "m04_skew" / prefix.rstrip(".")
    scratch.mkdir(parents=True, exist_ok=True)
    machine = {"load_average_1m_before": os.getloadavg()[0], "swap_before": _swap()}
    try:
        connectors = {}
        for bank in ("A", "B"):
            connectors[bank] = subprocess.Popen(
                [
                    sys.executable, "-m", "stream.connectors.run", "--bank", bank,
                    "--topic-prefix", prefix, "--group", f"{prefix}skew-{bank.lower()}",
                    "--idle-exit", str(CONNECTOR_IDLE_EXIT_S),
                    "--summary", str(scratch / f"connector_{bank}.json"),
                ],  # fmt: skip
                cwd=root, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            )  # fmt: skip
        time.sleep(6)  # let both join their groups before the first record
        started = time.time()
        subprocess.run(
            [
                sys.executable, "-m", "stream.replayer.replayer", "--ds", "hi_small",
                "--from", first_day, "--to", last_day, *pace, "--topic-prefix", prefix,
                "--run", "sk", "--out-dir", str(scratch),
            ],  # fmt: skip
            cwd=root, check=True, capture_output=True, text=True, timeout=1800,
        )  # fmt: skip
        replay_done = time.time()
        for bank, proc in connectors.items():
            out, _ = proc.communicate(timeout=1800)
            if proc.returncode != 0:
                raise RuntimeError(f"connector {bank} exited {proc.returncode}: {out[-1500:]}")
        connectors_done = time.time()
        summaries = {
            b: json.loads((scratch / f"connector_{b}.json").read_text()) for b in connectors
        }
        replay = json.loads((scratch / "replay_sk.json").read_text())
        data = read_canonical(f"{prefix}tx.canonical", schema)
        machine["load_average_1m_after"] = os.getloadavg()[0]
        machine["swap_after"] = _swap()
        messages_read = sum(len(c["ts"]) for c in data.values())
        skew = skew_over_partitions(
            {
                p: zip(c["ts"], (BANK_NAMES[b] for b in c["bank"]), strict=True)
                for p, c in data.items()
            }
        )
        rows = (
            (t, BANK_NAMES[b], None if e < 0 else e, k)
            for c in data.values()
            for t, b, e, k in zip(c["ts"], c["bank"], c["emit"], c["conn"], strict=True)
        )
        return {
            "pacing": name,
            "replayer_args": pace,
            "scratch_topic_prefix": prefix,
            "range": {"from": first_day, "to": last_day},
            "messages_read": messages_read,
            "replay": {
                k: replay[k]
                for k in (
                    "messages",
                    "total_messages",
                    "duration_seconds",
                    "achieved_messages_per_second",
                )
            },  # fmt: skip
            "wall_seconds": {
                "replayer": round(replay_done - started, 3),
                "until_connectors_exit": round(connectors_done - started, 3),
                "connector_idle_exit_included": CONNECTOR_IDLE_EXIT_S,
            },
            "connectors": {
                b: {k: s[k] for k in ("records_in", "records_out", "dlq", "seconds")}
                for b, s in summaries.items()
            },
            "machine": machine,
            "skew": skew,
            "by_bank_and_event_hour": lag_by_event_hour(rows, origin_ms=DAY1_START_MS),
        }
    finally:
        for future in admin.delete_topics(list(topics)).values():
            try:
                future.result(timeout=30)
            except Exception:  # noqa: BLE001 - cleanup must not hide the run's own failure
                pass


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ds", default="hi_small", choices=["hi_small"])
    parser.add_argument("--pacing", action="append", choices=sorted(PACINGS), help="default: all")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args(argv)
    common.require_data_root()
    names = args.pacing or list(PACINGS)
    if "connector-a" in " ".join(_running_containers()):
        parser.error("stop the compose connectors first (make down, or docker stop connector-a/b)")
    runs = [run_pacing(n, *PACINGS[n], common.ROOT) for n in names]
    doc = {
        "dataset": args.ds,
        "config": {
            "thresholds_ms": list(THRESHOLDS_MS),
            "connector_batch_size": 2000,
            "tx_canonical_partitions": CANONICAL_PARTITIONS,
            "raw_partitions_per_bank": RAW_PARTITIONS,
            "rate_semantics": "--rate is total messages per second over both banks",
            "containers_running": _running_containers(),
            "python": platform.python_version(),
        },
        "runs": runs,
        **common.provenance(),
    }
    out = args.out or common.ROOT / "results" / "M04" / args.ds / "preflight_skew.json"
    common.write_json(out, doc)
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
