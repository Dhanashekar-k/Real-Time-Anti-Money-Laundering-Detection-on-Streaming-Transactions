"""The drift monitor's state: per-day, per-bank accumulation, event-time day closing, the day file.

No Kafka here: `services/drift/main.py` feeds decoded rows, tests feed hand-built ones.

A day closes when the WATERMARK has passed its end plus a grace period (`grace_ms`, default 10
event-minutes). The watermark is per partition, as Flink's is: a partition's watermark is the
largest `event_ts_ms` it has delivered, a topic's is the MINIMUM over its partitions, and the
monitor's is the minimum over both topics. The largest value seen over all partitions (the first
version) is wrong: consumer lag differs by partition, so at a fast replay one partition runs hours
of event time ahead of another and the day closes while the slow one still holds its records (bank
A on 2022-09-10: 96,780 score rows against 112,799 feature rows). The per-partition minimum depends
on the data, not on the replay speed. With `partitions` given, no watermark exists until every
partition of the topic has delivered a record. The grace must cover how late a record can arrive
behind its own partition's watermark (Flink's bounded out-of-orderness, 2 event-minutes, and the
window timers): the largest such lateness seen is written to every day file (`max_lateness_ms`).

A record for a day that is already closed is counted in `late_after_close` and left out: a closed
day's file is final. `flush_all` writes the days still open when the monitor is stopped
(`complete: false`). `end_of_input` is for a stream known to be finished: every day before the day
of the last record is final (`complete: true`, nothing more can arrive), the last day is not.
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

from services.drift import core


class Monitor:
    def __init__(
        self,
        baseline: core.Baseline,
        thresholds: Callable[[], Mapping[str, float]],
        names_by_spec: Mapping[int, Sequence[str]],
        out_dir: Path,
        *,
        min_rows: int = core.MIN_RECORDS,
        excluded: Mapping[str, str] | None = None,
        grace_ms: int = 600_000,
        partitions: Mapping[str, int] | None = None,
        meta: Mapping[str, Any] | None = None,
    ) -> None:
        self.baseline, self.thresholds, self.names_by_spec = baseline, thresholds, names_by_spec
        self.out_dir, self.min_rows, self.grace_ms = out_dir, min_rows, grace_ms
        self.excluded = dict(core.EXCLUDED_FEATURES if excluded is None else excluded)
        self.meta = dict(meta or {})
        self.days: dict[str, dict[str, core.BankDay]] = defaultdict(
            lambda: defaultdict(core.BankDay)
        )
        self.closed: set[str] = set()
        self.late_after_close = 0
        self.expected = dict(partitions or {})  # topic -> partition count, when known
        self.part_wm: dict[str, dict[int, int]] = {"features": {}, "scores": {}}
        self.max_lateness_ms: dict[str, int] = {"features": 0, "scores": 0}
        self.spec_mismatch = 0

    # -- input ---------------------------------------------------------------------------
    def _bump(self, topic: str, partition: int, ts: int) -> None:
        marks = self.part_wm[topic]
        cur = marks.get(partition)
        if cur is None or ts > cur:
            marks[partition] = ts
        else:  # behind its own partition's watermark: how late can a record be?
            self.max_lateness_ms[topic] = max(self.max_lateness_ms[topic], cur - ts)

    def watermark(self, topic: str) -> int | None:
        """Minimum over the topic's partitions of the largest event time each has delivered."""
        marks = self.part_wm[topic]
        if not marks or len(marks) < self.expected.get(topic, 1):
            return None  # a partition that has delivered nothing yet could still hold any day
        return min(marks.values())

    def _group(
        self, topic: str, rows: Sequence[Mapping[str, Any]], partitions: Sequence[int]
    ) -> dict[tuple[str, str], list[int]]:
        groups: dict[tuple[str, str], list[int]] = defaultdict(list)
        for i, r in enumerate(rows):
            self._bump(topic, partitions[i], r["event_ts_ms"])
            day = core.day_of(r["event_ts_ms"])
            if day in self.closed:
                self.late_after_close += 1
                continue
            groups[(day, r["bank_id"])].append(i)
        return groups

    def add_features(
        self, rows: Sequence[Mapping[str, Any]], partitions: Sequence[int] | None = None
    ) -> None:
        """`partitions[i]` is the Kafka partition of `rows[i]` (default: all in partition 0)."""
        names = list(self.baseline.names)
        parts = partitions if partitions is not None else [0] * len(rows)
        usable, usable_parts = [], []
        for r, part in zip(rows, parts, strict=True):
            if list(self.names_by_spec[r["spec_version"]]) != names:
                self.spec_mismatch += 1  # another spec than the baseline's: not comparable
                self._bump("features", part, r["event_ts_ms"])  # it still moves the watermark
            else:
                usable.append(r)
                usable_parts.append(part)
        for (day, bank), idx in self._group("features", usable, usable_parts).items():
            matrix = np.array([usable[i]["values"] for i in idx], dtype=float)
            self.days[day][bank].add_features(self.baseline, matrix)

    def add_scores(
        self, rows: Sequence[Mapping[str, Any]], partitions: Sequence[int] | None = None
    ) -> None:
        thr = self.thresholds()
        parts = partitions if partitions is not None else [0] * len(rows)
        for (day, bank), idx in self._group("scores", rows, parts).items():
            scores = np.array([rows[i]["score"] for i in idx], dtype=float)
            versions = [str(rows[i]["model_version"]) for i in idx]
            self.days[day][bank].add_scores(self.baseline, scores, versions, thr.get(bank))

    # -- output --------------------------------------------------------------------------
    def close_ready(self) -> list[dict[str, Any]]:
        features, scores = self.watermark("features"), self.watermark("scores")
        if features is None or scores is None:
            return []
        wm = min(features, scores)
        ready = [d for d in sorted(self.days) if core.day_end_ms(d) + self.grace_ms <= wm]
        return [self._finish(d, complete=True) for d in ready]

    def end_of_input(self) -> list[dict[str, Any]]:
        """The topics are finished and read to the end. A day before the day of the last record
        can receive nothing more: it is complete. The last day may be cut: it is not."""
        last = max((v for marks in self.part_wm.values() for v in marks.values()), default=None)
        last_day = core.day_of(last) if last is not None else None
        return [
            self._finish(d, complete=last_day is not None and d < last_day)
            for d in sorted(self.days)
        ]

    def flush_all(self) -> list[dict[str, Any]]:
        return [self._finish(d, complete=False) for d in sorted(self.days)]

    def _finish(self, day: str, complete: bool) -> dict[str, Any]:
        banks = self.days.pop(day)
        self.closed.add(day)
        reports = {
            b: core.bank_report(self.baseline, b, banks[b], self.min_rows, self.excluded)
            for b in sorted(banks)
        }
        seen = {v for r in reports.values() for v in r["model_versions"]}
        for r in reports.values():
            r["alert_reasons"] = core.alert_reasons(r)
        doc = {
            "day": day,
            "complete": complete,
            "baseline": {
                "model_version": self.baseline.model_version,
                "source": self.baseline.source,
                "alerts_per_day_source": self.baseline.alerts_source,
                "alert_rate_source": self.baseline.alert_rate_source,
                "model_versions_scored_differ": bool(seen - {self.baseline.model_version}),
            },
            "config": {
                "min_rows": self.min_rows,
                "grace_ms": self.grace_ms,
                "watermark": "per partition, minimum over partitions and topics",
                "psi_floor": core.PSI_FLOOR,
                "watch": core.WATCH,
                "act": core.ACT,
                "features_over_act": core.FEATURES_OVER_ACT,
                "alerts_band": core.ALERTS_BAND,
                "excluded_from_rules": self.excluded,
                "retained_features": [n for n in self.baseline.names if n not in self.excluded],
            },
            "late_after_close_so_far": self.late_after_close,
            "max_lateness_ms_so_far": dict(self.max_lateness_ms),
            "watermark_ms": {t: self.watermark(t) for t in self.part_wm},
            "spec_mismatch_so_far": self.spec_mismatch,
            "banks": reports,
            "drift_alert": {
                "fired": any(r["alert_reasons"] for r in reports.values()),
                "by_bank": {
                    b: r["alert_reasons"] for b, r in reports.items() if r["alert_reasons"]
                },
            },
            **self.meta,
        }
        self.out_dir.mkdir(parents=True, exist_ok=True)
        (self.out_dir / f"{day}.json").write_text(json.dumps(doc, indent=2) + "\n")
        return doc
