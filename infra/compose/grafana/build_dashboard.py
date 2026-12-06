"""Generate dashboards/pipeline.json and drift.json (the M08 dashboards): dashboards as code.

    python infra/compose/grafana/build_dashboard.py          # rewrites dashboards/pipeline.json
    python infra/compose/grafana/build_dashboard.py --check  # exit 1 if the committed file differs

The JSON is committed (Grafana provisions it from disk, `make up-all`); this file is how it is
edited. `tests/unit/test_dashboard.py` fails when the two differ and when a panel queries a metric
name that nothing defines.

Metric names: the Python services define theirs (grep the names in `services/`, `stream/`); the
Flink ones were read from the reporter of flink:1.20.5-java17 with the feature job running
(operator_name labels: Source:_tx_canonical, dedupe_by_tx_id, legs, account_features, join_halves,
tx_features:_Writer, tx_late:_Writer). Watermark lag is the replayer's last event time minus the
slowest account_features watermark: replayed event time runs at `speedup` x wall time, so
"event time vs wall" has no meaning here, "event time vs what was sent" does.
"""

# ruff: noqa: E501  (PromQL expressions and panel descriptions are single long strings)
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

OUT = Path(__file__).resolve().parent / "dashboards" / "pipeline.json"
DS = {"type": "prometheus", "uid": "prometheus"}
FLINK = "flink_taskmanager_job_task_operator_"
WM = FLINK + "currentOutputWatermark"

Panel = dict[str, Any]


def target(expr: str, legend: str, ref: str) -> dict[str, Any]:
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref}


def ts(title: str, targets: list[tuple[str, str]], unit: str, desc: str, **extra: Any) -> Panel:
    return {
        "type": "timeseries",
        "title": title,
        "description": desc,
        "datasource": DS,
        "targets": [target(e, lg, chr(65 + i)) for i, (e, lg) in enumerate(targets)],
        "fieldConfig": {
            "defaults": {"unit": unit, "custom": {"lineWidth": 1, "fillOpacity": 8}, **extra},
            "overrides": [],
        },
        "options": {"legend": {"displayMode": "list", "placement": "bottom"}},
    }


def stat(title: str, expr: str, legend: str, desc: str) -> Panel:
    return {
        "type": "stat",
        "title": title,
        "description": desc,
        "datasource": DS,
        "targets": [target(expr, legend, "A")],
        "fieldConfig": {"defaults": {"unit": "none", "decimals": 0}, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "textMode": "value_and_name"},
    }


def panels() -> list[Panel]:
    return [
        ts(
            "Ingest rate by bank",
            [
                ('sum by (bank)(rate(records_out_total{job="replayer"}[1m]))', "replayer {{bank}}"),
                (
                    'sum by (bank)(rate(records_in_total{job=~"connectors.*"}[1m]))',
                    "connector {{bank}}",
                ),
            ],
            "ops",
            "Messages per second: the replayer's emit rate and what the connectors read, per bank.",
        ),
        ts(
            "DLQ rate",
            [
                ("sum by (job, error_code)(rate(dlq_total[1m]))", "{{job}} {{error_code}}"),
                # `dlq_total{error_code}` has no series until the first rejection, so with nothing
                # rejected the first query is empty and the panel said "No data" (kind, 2026-12-06,
                # tx.dlq held 0 records): this one is the total and is 0 when there is no series
                ("sum(rate(dlq_total[1m])) or on() vector(0)", "all services (0 = none rejected)"),
            ],
            "ops",
            "Records sent to tx.dlq per second, by service and error code (connectors, scorer). "
            "A counter has no series until its first increment: the second line is the total and "
            "reads 0 while nothing has been rejected.",
        ),
        ts(
            "Consumer lag per group",
            [("sum by (group)(kafka_consumergroup_lag)", "{{group}}")],
            "short",
            "High watermark minus committed offset, summed over partitions (ops/lag_exporter.py). "
            "A transactional topic can show about one residual offset per partition.",
        ),
        ts(
            "Flink records in/out per operator",
            [
                (f"sum by (operator_name)(rate({FLINK}numRecordsIn[1m]))", "{{operator_name}} in"),
                (
                    f"sum by (operator_name)(rate({FLINK}numRecordsOut[1m]))",
                    "{{operator_name}} out",
                ),
            ],
            "ops",
            "Records per second per operator, summed over subtasks. The series restart from 0 "
            "when the TaskManager is killed.",
        ),
        ts(
            "Flink watermark lag (event time)",
            [
                (
                    f'max(replayer_event_time_ms) - min({WM}{{operator_name="account_features"}} > 0)',
                    "sent - watermark",
                )
            ],
            "ms",
            "Event time of the last replayed message minus the slowest account_features watermark.",
        ),
        ts(
            "Checkpoint duration",
            [("flink_jobmanager_job_lastCheckpointDuration", "{{job_name}}")],
            "ms",
            "Duration of the last completed checkpoint.",
        ),
        ts(
            "Checkpoint size",
            [("flink_jobmanager_job_lastCheckpointSize", "{{job_name}}")],
            "bytes",
            "Size of the last completed checkpoint (incremental: the part written for it).",
        ),
        ts(
            "Late legs",
            [(f"sum(rate({FLINK}late_legs[1m]))", "late legs/s")],
            "ops",
            "Legs behind the watermark, sent to tx.late. Resets with a TaskManager restart.",
        ),
        ts(
            "Duplicates dropped (Flink dedupe)",
            [(f"sum(rate({FLINK}duplicates_dropped[1m]))", "dropped/s")],
            "ops",
            "tx_ids seen twice, dropped by dedupe_by_tx_id (a connector restart replays a batch).",
        ),
        ts(
            "Scorer rows/s",
            [('rate(rows_scored_total{job="scorer"}[1m])', "scored/s")],
            "ops",
            "Scores produced per second.",
        ),
        ts(
            "Scorer batch p99",
            [
                (
                    'histogram_quantile(0.99, sum by (le)(rate(batch_seconds_bucket{job="scorer"}[1m])))',
                    "p99",
                ),
                (
                    'histogram_quantile(0.5, sum by (le)(rate(batch_seconds_bucket{job="scorer"}[1m])))',
                    "p50",
                ),
            ],
            "s",
            "Seconds per scored batch (poll, score, produce, flush, commit).",
        ),
        ts(
            "Alerts per minute per bank",
            [("sum by (bank)(rate(alerts_by_bank_total[1m])) * 60", "{{bank}}")],
            "short",
            "Alerts inserted per minute.",
        ),
        ts(
            "End-to-end latency p50/p99",
            [
                (
                    "histogram_quantile(0.5, sum by (le)(rate(e2e_latency_ms_bucket[1m])))",
                    "to scored p50",
                ),
                (
                    "histogram_quantile(0.99, sum by (le)(rate(e2e_latency_ms_bucket[1m])))",
                    "to scored p99",
                ),
                (
                    "histogram_quantile(0.5, sum by (le)(rate(alert_latency_ms_bucket[1m])))",
                    "to alert p50",
                ),
                (
                    "histogram_quantile(0.99, sum by (le)(rate(alert_latency_ms_bucket[1m])))",
                    "to alert p99",
                ),
            ],
            "ms",
            "Replay emit time to scored (every score) and to alert (alerts only). A fault shows as "
            "a spike; a replayed backlog inflates it.",
        ),
        ts(
            "Duplicates suppressed (alert service)",
            [
                ("sum(rate(duplicates_suppressed_total[1m]))", "suppressed/s"),
                ("sum(increase(duplicates_suppressed_total[15m]))", "last 15 min"),
            ],
            "short",
            "Deliveries absorbed by the unique key on alerts.tx_id (at-least-once, made idempotent).",
        ),
        stat(
            "model_version (scorer)",
            'model_version{job="scorer"}',
            "version",
            "The model version the scorer last scored with. Pinned by number in the chaos runs.",
        ),
        ts(
            "Targets up",
            [('up{job!="prometheus"}', "{{job}} {{instance}}")],
            "short",
            "1 = scraped. Host processes (scorer, alerts, replayer, connectors) show 0 when not running.",
            min=0,
            max=1,
        ),
    ]


def psi_lines(panel: Panel) -> Panel:
    """Draw the watch (0.1) and act (0.25) levels on a PSI panel."""
    d = panel["fieldConfig"]["defaults"]
    d["custom"]["thresholdsStyle"] = {"mode": "line"}
    d["thresholds"] = {
        "mode": "absolute",
        "steps": [
            {"color": "green", "value": None},
            {"color": "yellow", "value": 0.1},
            {"color": "red", "value": 0.25},
        ],
    }
    return panel


def drift_panels() -> list[Panel]:
    """The drift monitor (services/drift): gauges set when an event-time day closes."""
    return [
        psi_lines(
            ts(
                "Score PSI per bank",
                [("score_psi", "{{bank}}")],
                "none",
                "PSI of the day's scores against the validation-score deciles of the serving model. "
                "0.1 = watch, 0.25 = act (an industry rule of thumb, not a statistical test). One "
                "point per closed event-time day.",
            )
        ),
        psi_lines(
            ts(
                "Top 10 feature PSI",
                [("topk(10, max by (feature)(feature_psi))", "{{feature}}")],
                "none",
                "The ten features with the largest PSI over the banks, last closed day.",
            )
        ),
        ts(
            "Features over PSI 0.25",
            [("count by (bank)(feature_psi > 0.25)", "{{bank}}")],
            "short",
            "Features whose PSI is above 0.25 on the last closed day. 3 or more is a drift alert.",
        ),
        ts(
            "Alert rate per 1k transactions vs baseline",
            [
                ("alerts_per_1k_tx", "alerts per 1k {{bank}}"),
                ("alerts_per_1k_tx_baseline", "baseline {{bank}}"),
                ("alerts_per_1k_tx_baseline * 1.5", "baseline +50% {{bank}}"),
                ("alerts_per_1k_tx_baseline * 0.5", "baseline -50% {{bank}}"),
            ],
            "short",
            "Scores at or above the bank's threshold per 1,000 scored transactions on the last closed "
            "day, against the serving thresholds' validation rate; the +-50% lines are a reference band. "
            "Operational gauge only: NOT a drift rule (it fired on training-window days, so it "
            "follows the day's laundering prevalence and volume). Alerts per day (alerts_per_day) "
            "follows the day's volume and is not judged either.",
        ),
        stat(
            "Drift alert (last closed day)",
            "max by (bank)(drift_alert)",
            "{{bank}}",
            "1 = a drift rule fired for that bank on the last closed day. The monitor writes an "
            "audit_log row (system:drift) and does NOT retrain.",
        ),
        ts(
            "Drift monitor input",
            [('sum by (topic)(rate(records_in_total{job="drift"}[1m]))', "{{topic}}")],
            "ops",
            "Records per second the monitor consumes from tx.features and tx.scores.",
        ),
    ]


DASHBOARDS: dict[str, dict[str, Any]] = {
    "pipeline.json": {
        "uid": "aml-pipeline",
        "title": "Pipeline",
        "tags": ["stream-aml", "m08"],
        "panels": panels,
    },
    "drift.json": {
        "uid": "aml-drift",
        "title": "Drift",
        "tags": ["stream-aml", "m08", "drift"],
        "panels": drift_panels,
    },
}


def dashboard(name: str = "pipeline.json") -> dict[str, Any]:
    spec = DASHBOARDS[name]
    out = []
    for i, p in enumerate(spec["panels"]()):
        w, h = (6, 5) if p["type"] == "stat" else (12, 8)
        out.append(
            {**p, "id": i + 1, "gridPos": {"h": h, "w": w, "x": (i % 2) * 12, "y": (i // 2) * 8}}
        )
    return {
        "uid": spec["uid"],
        "title": spec["title"],
        "tags": spec["tags"],
        "timezone": "browser",
        "schemaVersion": 39,
        "version": 1,
        "refresh": "10s",
        "time": {"from": "now-30m", "to": "now"},
        "editable": True,
        "panels": out,
    }


def render(name: str = "pipeline.json") -> str:
    return json.dumps(dashboard(name), indent=2, sort_keys=False) + "\n"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--check", action="store_true")
    args = p.parse_args(argv)
    bad = 0
    for name in DASHBOARDS:
        path = OUT.parent / name
        text = render(name)
        if args.check:
            if not path.is_file() or path.read_text() != text:
                print(f"{path} differs from the generator: run it without --check", file=sys.stderr)
                bad = 1
            continue
        path.write_text(text)
        print(f"wrote {path} ({len(dashboard(name)['panels'])} panels)")
    return bad


if __name__ == "__main__":
    raise SystemExit(main())
