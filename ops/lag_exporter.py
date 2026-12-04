"""Consumer-group lag as Prometheus metrics (M08 step 1): committed offsets vs high watermarks.

    python ops/lag_exporter.py [--port 9308] [--brokers redpanda:9092] [--interval 5]

Per scrape (cached `--interval` seconds) it lists the groups, reads each group's committed offsets
with the admin client, and each partition's low and high watermark with a throw-away consumer:

    kafka_consumergroup_committed_offset{group,topic,partition}
    kafka_topic_high_watermark{topic,partition}
    kafka_consumergroup_lag{group,topic,partition}        high watermark - committed (>= 0)
    kafka_consumergroup_lag_sum{group,topic}
    kafka_lag_exporter_up / kafka_lag_exporter_scrape_seconds

A group that has not committed a partition yet reports its lag as the whole partition
(high - low), because that is what it would have to read.

Transactional topics: the high watermark is not the last STABLE offset, and a commit marker takes
an offset that a consumer never sees as a message, so a fully caught-up `read_committed` group can
show up to one residual offset per partition on a topic Flink writes (`tx.features`). Whether
Redpanda counts the marker in its high watermark was not measured when this was written (TBD): the
drain in `ops/chaos_session.py` takes a per-topic tolerance for it instead of assuming 0.

Standalone on purpose: it imports only confluent-kafka and prometheus-client, so the same file runs
on the host and in the connector image (compose mounts it; no rebuild).
"""

from __future__ import annotations

import argparse
import os
import time
from collections.abc import Iterable, Iterator
from typing import Any

DEFAULT_BROKERS = os.environ.get("AML_KAFKA_BROKERS", "localhost:19092")
SKIP_GROUP_PREFIXES = ("lag-exporter",)


def lag(high: int, low: int, committed: int | None) -> int:
    """Messages a group still has to read in one partition. No commit yet: everything retained."""
    if committed is None or committed < 0:
        return max(0, high - low)
    return max(0, high - committed)


class Sampler:
    """One snapshot of every group's lag. Needs a broker; `collect` is what the exporter calls."""

    def __init__(self, brokers: str) -> None:
        from confluent_kafka import Consumer
        from confluent_kafka.admin import AdminClient

        conf = {
            "bootstrap.servers": brokers,
            "broker.address.family": os.environ.get("AML_KAFKA_ADDRESS_FAMILY", "v4"),
        }
        self._admin = AdminClient(conf)
        self._consumer = Consumer(
            {**conf, "group.id": "lag-exporter-watermarks", "enable.auto.commit": False}
        )

    def groups(self) -> list[str]:
        listing = self._admin.list_consumer_groups(request_timeout=10).result()
        return sorted(
            g.group_id for g in listing.valid if not g.group_id.startswith(SKIP_GROUP_PREFIXES)
        )

    def committed(self, group: str) -> dict[tuple[str, int], int]:
        from confluent_kafka import ConsumerGroupTopicPartitions

        fut = self._admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(group)], request_timeout=10
        )[group]
        return {(tp.topic, tp.partition): tp.offset for tp in fut.result().topic_partitions}

    def watermarks(self, topic: str, partition: int) -> tuple[int, int]:
        from confluent_kafka import TopicPartition

        low, high = self._consumer.get_watermark_offsets(
            TopicPartition(topic, partition), timeout=10
        )
        return low, high

    def collect(self) -> dict[str, Any]:
        marks: dict[tuple[str, int], tuple[int, int]] = {}
        rows: list[tuple[str, str, int, int, int]] = []  # group, topic, partition, committed, lag
        for group in self.groups():
            for (topic, part), off in self.committed(group).items():
                if (topic, part) not in marks:
                    marks[(topic, part)] = self.watermarks(topic, part)
                low, high = marks[(topic, part)]
                rows.append((group, topic, part, off, lag(high, low, off)))
        return {"marks": marks, "rows": rows}


def families(snapshot: dict[str, Any]) -> Iterator[Any]:
    """Prometheus metric families for one snapshot (pure: a test feeds a hand-built one)."""
    from prometheus_client.core import GaugeMetricFamily

    high = GaugeMetricFamily(
        "kafka_topic_high_watermark", "high watermark", labels=["topic", "partition"]
    )
    for (topic, part), (_low, hi) in sorted(snapshot["marks"].items()):
        high.add_metric([topic, str(part)], hi)
    committed = GaugeMetricFamily(
        "kafka_consumergroup_committed_offset",
        "committed offset (-1001: none)",
        labels=["group", "topic", "partition"],
    )
    per_part = GaugeMetricFamily(
        "kafka_consumergroup_lag",
        "high watermark minus committed offset",
        labels=["group", "topic", "partition"],
    )
    total = GaugeMetricFamily(
        "kafka_consumergroup_lag_sum", "lag summed over partitions", labels=["group", "topic"]
    )
    sums: dict[tuple[str, str], int] = {}
    for group, topic, part, off, behind in snapshot["rows"]:
        committed.add_metric([group, topic, str(part)], off)
        per_part.add_metric([group, topic, str(part)], behind)
        sums[(group, topic)] = sums.get((group, topic), 0) + behind
    for (group, topic), n in sorted(sums.items()):
        total.add_metric([group, topic], n)
    yield from (high, committed, per_part, total)


class LagCollector:
    """Registered with prometheus_client; samples at most once per `interval` seconds."""

    def __init__(self, sampler: Any, interval: float, clock: Any = time.monotonic) -> None:
        self._sampler, self._interval, self._clock = sampler, interval, clock
        self._at = -1e18
        self._snapshot: dict[str, Any] = {"marks": {}, "rows": []}
        self._ok = 0.0
        self._seconds = 0.0

    def collect(self) -> Iterable[Any]:
        from prometheus_client.core import GaugeMetricFamily

        if self._clock() - self._at >= self._interval:
            started = time.perf_counter()
            try:
                self._snapshot, self._ok = self._sampler.collect(), 1.0
            except Exception:  # noqa: BLE001 - a broker outage must show as up=0, not kill the exporter
                self._ok = 0.0
            self._seconds = time.perf_counter() - started
            self._at = self._clock()
        yield from families(self._snapshot if self._ok else {"marks": {}, "rows": []})
        up = GaugeMetricFamily("kafka_lag_exporter_up", "1 if the last sample worked")
        up.add_metric([], self._ok)
        took = GaugeMetricFamily("kafka_lag_exporter_scrape_seconds", "last sample duration")
        took.add_metric([], self._seconds)
        yield up
        yield took


def main(argv: list[str] | None = None) -> int:
    from prometheus_client import REGISTRY, start_http_server

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--port", type=int, default=9308)
    p.add_argument("--brokers", default=DEFAULT_BROKERS)
    p.add_argument("--interval", type=float, default=5.0)
    args = p.parse_args(argv)
    REGISTRY.register(LagCollector(Sampler(args.brokers), args.interval))
    start_http_server(args.port)
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    raise SystemExit(main())
