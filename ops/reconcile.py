"""Reconciliation of a fault run against the golden run (M08 step 4).

    uv run python -m ops.reconcile golden [--force]        # = make golden-run (cached)
    uv run python -m ops.reconcile summarize      # results/M08/run_*/reconcile.json -> summary.json

What is here and who owns it:

- `compare(expected, actual)` is HUMAN-OWNED (`OWNER: human`, CLAUDE.md rule 4); the owner had it
  written on 2026-12-04, its decisions are in its docstring. Everything else in this file
  collects, stores and reports.
- The golden run: the same slice, the same pinned model version and thresholds, NO faults. Its
  alerts and scores are the expectation (`results/M08/golden/expected.json` + a parquet of the
  scores), cached: a fault run reads it and does not recompute it.
  `make golden-run` writes it (it is not the M2 `make golden`).
- A fault run's evidence: the alerts in Postgres, every record of `tx.scores` read with
  `read_committed`, the alert service's `duplicates_suppressed_total`, and Flink's late legs,
  duplicates dropped and orphan halves. Counters that restart with a killed process are summed
  across the restarts (`ResetAwareCounter`), so they are lower bounds: what was counted between
  the last scrape and the kill is gone.
- The writer: `reconcile.json` per run and `summary.json` (median and maximum of each number).

No number here is typed in: each comes from the run's own collected data.
"""

from __future__ import annotations

import argparse
import json
import statistics
import sys
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results" / "M08"
GOLDEN_DIR = RESULTS / "golden"
SCORE_SCHEMA_PATH = ROOT / "contracts" / "score.avsc"

# What a run must show to count as correct (M08 Definition of Done). Not typed per run: the verdict
# in reconcile.json is computed from the report with these.
MUST_BE_ZERO = ("lost", "extra", "dup_cases", "score_mismatches")
REPORTED_NOT_HIDDEN = ("duplicates_produced", "duplicates_suppressed")


# --- the comparison (HUMAN-OWNED) ---------------------------------------------------------------


@dataclass(frozen=True)
class Expected:
    """The golden run: no faults, same slice, same model version, same thresholds."""

    alerts: frozenset[int]  # tx_ids that raised an alert
    scores: Mapping[int, float]  # tx_id -> score (one per tx_id: the golden run has no duplicates)


@dataclass(frozen=True)
class Actual:
    """What the fault run left behind."""

    alerts: frozenset[int]  # SELECT tx_id FROM alerts
    # (bank_id, subject_key, case_day) of EVERY row of `cases`, not a set: a repeated key is the
    # violation `dup_cases` looks for (the unique constraint makes it impossible; check anyway)
    case_keys: Sequence[tuple[str, str, str]]
    # (tx_id, score) of EVERY record of tx.scores for the slice, read_committed, duplicates included
    score_records: Sequence[tuple[int, float]]


@dataclass(frozen=True)
class ReconcileReport:
    lost: list[int] = field(default_factory=list)  # in expected.alerts, not in actual.alerts
    extra: list[int] = field(default_factory=list)  # in actual.alerts, not in expected.alerts
    dup_cases: list[tuple[str, str, str]] = field(default_factory=list)  # repeated case keys
    duplicates_produced: dict[int, int] = field(default_factory=dict)  # tx_id -> records (> 1)
    score_mismatches: list[int] = field(default_factory=list)  # tx_ids scoring differently


def compare(expected: Expected, actual: Actual) -> ReconcileReport:  # OWNER: human
    """Compare a fault run with the golden run.

    Returns a `ReconcileReport` with five outputs (M08 step 4):

    - `lost`: tx_ids that should have alerted and did not = expected.alerts - actual.alerts.
      MUST be empty: an alert lost after a crash is the failure this milestone hunts.
    - `extra`: tx_ids that alerted and should not have = actual.alerts - expected.alerts. MUST be
      empty; non-empty means non-determinism (a model swap during the run, an ordering bug).
    - `dup_cases`: case keys that occur more than once in `actual.case_keys`. Empty by
      construction (unique constraint); checked anyway.
    - `duplicates_produced`: tx_ids with more than one record in `actual.score_records`, with the
      record count. EXPECTED non-empty after a scorer kill (at-least-once): reported, not a failure.
    - `score_mismatches`: tx_ids whose score differs from `expected.scores`. MUST be empty (the
      features and the model are deterministic).

    Decisions (the owner's, 2026-12-04):
      - Scores are compared EXACTLY (`==` on float64). The same booster on the same features gives
        the same bits, which holds only if inference is single-threaded: chaos runs pin the scorer
        to one inference thread (`--inference-threads 1`) and the golden run records it, so a
        tolerance would hide exactly what this check is for. A NaN never equals anything, so a NaN
        score is a mismatch.
      - A mismatch is counted once PER TX_ID, not per record: a tx_id is in `score_mismatches` if
        ANY of its records differs from the golden score (every record is compared with the golden
        score, not with the first record, so two records that disagree cannot both be right).
      - A tx_id scored in `actual` but not in `expected.scores` is a score mismatch (there is no
        golden score for it to equal), and so is one in `expected.scores` that `actual` never
        scored (the missing tail of the end-of-stream bug would otherwise pass unnoticed unless it
        happened to hold an alert).
      - Every list is in ascending order (tx_id, or the case key tuple); `duplicates_produced` is
        a dict in ascending tx_id order.
    """
    lost = sorted(expected.alerts - actual.alerts)
    extra = sorted(actual.alerts - expected.alerts)
    dup_cases = sorted(k for k, n in Counter(actual.case_keys).items() if n > 1)
    records = Counter(tx_id for tx_id, _ in actual.score_records)
    duplicates_produced = {tx_id: n for tx_id, n in sorted(records.items()) if n > 1}
    differing = {
        tx_id
        for tx_id, score in actual.score_records
        if tx_id not in expected.scores or score != expected.scores[tx_id]
    }
    differing |= expected.scores.keys() - records.keys()
    return ReconcileReport(lost, extra, dup_cases, duplicates_produced, sorted(differing))


def verdict(report: ReconcileReport) -> dict[str, Any]:
    """The four must-be-zero numbers and `duplicates_produced` (reported, not a failure). Pure."""
    counts = {
        "lost": len(report.lost),
        "extra": len(report.extra),
        "dup_cases": len(report.dup_cases),
        "score_mismatches": len(report.score_mismatches),
        "duplicates_produced": len(report.duplicates_produced),
    }
    return {**counts, "passed": all(counts[k] == 0 for k in MUST_BE_ZERO)}


# --- counters that restart with their process ---------------------------------------------------


class ResetAwareCounter:
    """Total of a Prometheus-style counter that drops back when its process is killed and restarted.

    `observe(v)` with v below the previous reading means a restart: the new reading is a fresh
    segment. The total is the sum of the segments' last readings. What a segment counted after its
    last scrape and before the kill is NOT in the total, so it is a lower bound; `resets` says how
    many restarts were seen (0 = exact up to the last scrape).
    """

    def __init__(self) -> None:
        self._closed = 0.0
        self._last: float | None = None
        self.resets = 0
        self.samples = 0

    def observe(self, value: float) -> None:
        self.samples += 1
        if self._last is not None and value < self._last:
            self._closed += self._last
            self.resets += 1
        self._last = value

    @property
    def total(self) -> float | None:
        return None if self._last is None else self._closed + self._last


def parse_prometheus(text: str, names: Iterable[str]) -> dict[str, float]:
    """Sum of every sample of each wanted metric name in a text exposition (labels ignored)."""
    wanted = set(names)
    sums: dict[str, float] = {}
    for line in text.splitlines():
        if not line or line[0] == "#":
            continue
        name = line.split("{", 1)[0].split(" ", 1)[0]
        if name in wanted:
            sums[name] = sums.get(name, 0.0) + float(line.rsplit(" ", 1)[1])
    return sums


# --- collecting a run's evidence ----------------------------------------------------------------


def read_alerts(pool: Any) -> tuple[frozenset[int], list[tuple[str, str, str]]]:
    """Alert tx_ids and every case key, from the run's database."""
    with pool.connection() as conn:
        alerts = frozenset(r[0] for r in conn.execute("SELECT tx_id FROM alerts").fetchall())
        keys = [
            (r[0], r[1], str(r[2]))
            for r in conn.execute("SELECT bank_id, subject_key, case_day FROM cases").fetchall()
        ]
    return alerts, keys


def read_score_records(
    topic: str, brokers: str, timeout_s: float = 600.0
) -> tuple[list[tuple[int, float]], dict[str, int]]:
    """EVERY record of the scores topic, `read_committed`, from the first offset to the end.

    Returns ((tx_id, score) per record, records per model_version). Reads to the high watermark
    seen when it starts; the run is drained before this is called, so nothing is still arriving.
    """
    import time

    from confluent_kafka import Consumer, TopicPartition

    from services.common import avro_wire
    from stream.settings import CLIENT_CONFIG, SCHEMA_REGISTRY

    schema = json.loads(SCORE_SCHEMA_PATH.read_text())
    decoder = avro_wire.Decoder(avro_wire.ConfluentRegistry(SCHEMA_REGISTRY), schema)
    consumer = Consumer(
        {
            "bootstrap.servers": brokers,
            **CLIENT_CONFIG,
            "group.id": f"reconcile-{time.time_ns()}",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "auto.offset.reset": "earliest",
            "enable.partition.eof": True,
        }
    )
    records: list[tuple[int, float]] = []
    versions: dict[str, int] = {}
    try:
        parts = sorted(consumer.list_topics(topic, timeout=30).topics[topic].partitions)
        consumer.assign([TopicPartition(topic, p, 0) for p in parts])
        done: set[int] = set()
        deadline = time.monotonic() + timeout_s
        while len(done) < len(parts):
            if time.monotonic() > deadline:
                raise TimeoutError(f"reading {topic}: {len(done)}/{len(parts)} partitions in time")
            for m in consumer.consume(5000, 1.0):
                err = m.error()
                if err is not None:
                    if err.code() == -191:  # _PARTITION_EOF
                        done.add(m.partition())
                        continue
                    raise RuntimeError(f"consumer error: {err}")
                row = decoder.decode(m.value())
                records.append((int(row["tx_id"]), float(row["score"])))
                versions[row["model_version"]] = versions.get(row["model_version"], 0) + 1
    finally:
        consumer.close()
    return records, versions


def build_actual(pool: Any, scores_topic: str, brokers: str) -> tuple[Actual, dict[str, int]]:
    alerts, case_keys = read_alerts(pool)
    records, versions = read_score_records(scores_topic, brokers)
    return Actual(alerts, case_keys, records), versions


# --- the golden cache and the writers -----------------------------------------------------------


def expected_from_actual(actual: Actual) -> Expected:
    """The golden run's expectation. A tx_id with two records is a golden-run failure, not an
    expectation: the cache refuses it."""
    scores: dict[int, float] = {}
    for tx_id, score in actual.score_records:
        if tx_id in scores:
            raise ValueError(f"the golden run scored tx_id {tx_id} twice: not a clean reference")
        scores[tx_id] = score
    return Expected(actual.alerts, scores)


def write_expected(
    expected: Expected, meta: Mapping[str, Any], directory: Path = GOLDEN_DIR
) -> Path:
    """`expected.json` (meta + the alert ids) and `expected_scores.parquet` (tx_id, score: float64
    round-trips exactly; a JSON of ~500 k scores would be ~20 MB)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    directory.mkdir(parents=True, exist_ok=True)
    ids = sorted(expected.scores)
    table = pa.table(
        {
            "tx_id": pa.array(ids, pa.int64()),
            "score": pa.array([expected.scores[i] for i in ids], pa.float64()),
        }
    )
    pq.write_table(table, directory / "expected_scores.parquet", compression="zstd")
    path = directory / "expected.json"
    path.write_text(
        json.dumps(
            {
                **meta,
                "n_alerts": len(expected.alerts),
                "n_scores": len(expected.scores),
                "alerts": sorted(expected.alerts),
            },
            indent=1,
        )
        + "\n"
    )
    return path


def read_expected(directory: Path = GOLDEN_DIR) -> tuple[Expected, dict[str, Any]]:
    import pyarrow.parquet as pq

    doc = json.loads((directory / "expected.json").read_text())
    table = pq.read_table(directory / "expected_scores.parquet")
    scores = dict(zip(table["tx_id"].to_pylist(), table["score"].to_pylist(), strict=True))
    meta = {k: v for k, v in doc.items() if k != "alerts"}
    return Expected(frozenset(doc["alerts"]), scores), meta


def save_actual(actual: Actual, directory: Path) -> dict[str, str]:
    """Keep what a fault run left behind, so `compare` can be (re)run without the pipeline: the
    run's database and topics are deleted when it ends. Written to `var/chaos/run_<i>/` (about 8 MB
    of scores a run: not results/); `recompare --run i` reads them back."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    directory.mkdir(parents=True, exist_ok=True)
    ids = [t for t, _ in actual.score_records]
    scores = pa.table(
        {
            "tx_id": pa.array(ids, pa.int64()),
            "score": pa.array([x for _, x in actual.score_records], pa.float64()),
        }
    )
    pq.write_table(scores, directory / "actual_scores.parquet", compression="zstd")
    cases = pa.table({k: [c[i] for c in actual.case_keys] for i, k in enumerate(CASE_FIELDS)})
    pq.write_table(cases, directory / "actual_case_keys.parquet", compression="zstd")
    (directory / "actual_alerts.json").write_text(json.dumps(sorted(actual.alerts)) + "\n")
    return {"scores": "actual_scores.parquet", "case_keys": "actual_case_keys.parquet",
            "alerts": "actual_alerts.json"}  # fmt: skip


CASE_FIELDS = ("bank_id", "subject_key", "case_day")


def load_actual(directory: Path) -> Actual:
    import pyarrow.parquet as pq

    scores = pq.read_table(directory / "actual_scores.parquet")
    cases = pq.read_table(directory / "actual_case_keys.parquet")
    return Actual(
        frozenset(json.loads((directory / "actual_alerts.json").read_text())),
        list(zip(*(cases[k].to_pylist() for k in CASE_FIELDS), strict=True)),
        list(zip(scores["tx_id"].to_pylist(), scores["score"].to_pylist(), strict=True)),
    )


def report_dict(report: ReconcileReport, listed: int = 50) -> dict[str, Any]:
    """The report as JSON: counts plus the first `listed` ids of each output."""
    return {
        "lost": {"count": len(report.lost), "first": report.lost[:listed]},
        "extra": {"count": len(report.extra), "first": report.extra[:listed]},
        "dup_cases": {"count": len(report.dup_cases), "first": report.dup_cases[:listed]},
        "duplicates_produced": {
            "count": len(report.duplicates_produced),
            "records_beyond_the_first": sum(n - 1 for n in report.duplicates_produced.values()),
            "first": dict(list(report.duplicates_produced.items())[:listed]),
        },
        "score_mismatches": {
            "count": len(report.score_mismatches),
            "first": report.score_mismatches[:listed],
        },
    }


def write_run(run_dir: Path, document: Mapping[str, Any]) -> Path:
    run_dir.mkdir(parents=True, exist_ok=True)
    path = run_dir / "reconcile.json"
    path.write_text(json.dumps(document, indent=2, default=str) + "\n")
    return path


# the numbers summarized across runs, by their path in reconcile.json
SUMMARY_FIELDS = {
    "lost": ("report", "lost", "count"),
    "extra": ("report", "extra", "count"),
    "dup_cases": ("report", "dup_cases", "count"),
    "score_mismatches": ("report", "score_mismatches", "count"),
    "duplicates_produced": ("report", "duplicates_produced", "count"),
    "duplicates_produced_extra_records": (
        "report",
        "duplicates_produced",
        "records_beyond_the_first",
    ),
    "duplicates_suppressed": ("evidence", "duplicates_suppressed", "total"),
    "flink_late_legs": ("evidence", "flink", "late_legs", "total"),
    "flink_duplicates_dropped": ("evidence", "flink", "duplicates_dropped", "total"),
    "flink_orphan_halves": ("evidence", "flink", "orphan_halves", "total"),
    "score_records": ("evidence", "score_records"),
    "alerts": ("evidence", "alerts"),
    "faults_fired": ("faults_fired",),
}


def _dig(doc: Mapping[str, Any], path: Sequence[str]) -> float | None:
    cur: Any = doc
    for key in path:
        if not isinstance(cur, Mapping) or key not in cur:
            return None
        cur = cur[key]
    return float(cur) if isinstance(cur, int | float) and not isinstance(cur, bool) else None


def summarize(runs: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    """Median and maximum of each number over the runs, and how many runs had a value.

    A run that did not produce a number (None) is left out of that number's median and maximum
    and counted in `missing`; a run flagged invalid is counted but never hides a failure.
    """
    out: dict[str, Any] = {}
    for name, path in SUMMARY_FIELDS.items():
        values = [v for r in runs if (v := _dig(r, path)) is not None]
        out[name] = {
            "median": statistics.median(values) if values else None,
            "max": max(values) if values else None,
            "runs_with_value": len(values),
            "missing": len(runs) - len(values),
        }
    verdicts = [r.get("verdict", {}) for r in runs]
    return {
        "runs": len(runs),
        "runs_passed": sum(1 for v in verdicts if v.get("passed") is True),
        "runs_failed": sum(1 for v in verdicts if v.get("passed") is False),
        "runs_invalid": sum(1 for r in runs if r.get("invalid")),
        "numbers": out,
    }


def per_run_row(run: Mapping[str, Any], faults: Mapping[str, Any] | None) -> dict[str, Any]:
    """One line per run: the four must-be-zero numbers, the duplicates produced (tx_ids and records
    beyond the first) and suppressed, and which faults fired during the replay. Read from the run's
    own files; a missing value stays None."""
    verdict = run.get("verdict") or {}
    report = run.get("report") or {}
    events = (faults or {}).get("events") or []
    return {
        "run": run.get("run"),
        "passed": verdict.get("passed"),
        "invalid": run.get("invalid"),
        **{k: verdict.get(k) for k in MUST_BE_ZERO},
        "duplicates_produced": verdict.get("duplicates_produced"),
        "duplicates_produced_extra_records": _dig(
            report, ("duplicates_produced", "records_beyond_the_first")
        ),
        "duplicates_suppressed": _dig(run, ("evidence", "duplicates_suppressed", "total")),
        "faults_during_replay": [e["kind"] for e in events if e.get("during_replay")],
    }


def write_summary(results_dir: Path = RESULTS, git_sha: str | None = None) -> Path:
    runs, rows = [], []
    for path in sorted(results_dir.glob("run_*/reconcile.json"), key=lambda p: _run_index(p)):
        run = json.loads(path.read_text())
        runs.append(run)
        faults_path = path.parent / "faults.json"
        faults = json.loads(faults_path.read_text()) if faults_path.is_file() else None
        rows.append(per_run_row(run, faults))
    doc = {
        "git_sha": git_sha, **summarize(runs), "run_dirs": [r.get("run") for r in runs],
        "per_run": rows,
    }  # fmt: skip
    path = results_dir / "summary.json"
    path.write_text(json.dumps(doc, indent=2) + "\n")
    return path


def _run_index(path: Path) -> int:
    try:
        return int(path.parent.name.split("_", 1)[1])
    except (IndexError, ValueError):
        return 10**9


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("golden", help="run (or reuse) the no-fault reference run")
    g.add_argument("--force", action="store_true", help="recompute even if cached")
    g.add_argument("--model-version", help="default: meta.model_version of the thresholds file")
    g.add_argument("--speedup", type=int, help="replay speedup (default: chaos_session.SPEEDUP)")
    sub.add_parser("summarize", help="results/M08/run_*/reconcile.json -> summary.json")
    r = sub.add_parser("recompare", help="run compare() on a saved run (no pipeline needed)")
    r.add_argument("--run", type=int, required=True)
    args = p.parse_args(argv)
    if args.cmd == "recompare":
        expected, _ = read_expected()
        report = compare(expected, load_actual(ROOT / "var" / "chaos" / f"run_{args.run}"))
        print(
            json.dumps({"verdict": verdict(report), **report_dict(report)}, indent=2, default=str)
        )
        return 0 if verdict(report)["passed"] else 1
    if args.cmd == "summarize":
        from batch.spark import common

        print(write_summary(git_sha=common.provenance().get("git_sha")))
        return 0
    from ops import chaos_session

    return chaos_session.golden_main(
        force=args.force,
        model_version=args.model_version,
        speedup=args.speedup or chaos_session.SPEEDUP,
    )


if __name__ == "__main__":
    sys.exit(main())
