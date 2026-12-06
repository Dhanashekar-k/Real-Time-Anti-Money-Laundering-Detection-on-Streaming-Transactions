"""The Pipeline dashboard (infra/compose/grafana): in step with its generator, and every metric it
queries is defined somewhere (a typo shows as an empty panel, which looks like "no faults")."""

import importlib.util
import json
import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
GEN = ROOT / "infra" / "compose" / "grafana" / "build_dashboard.py"
DASH_DIR = ROOT / "infra" / "compose" / "grafana" / "dashboards"
JSON_PATH = DASH_DIR / "pipeline.json"
DRIFT_PATH = DASH_DIR / "drift.json"

# Read from the Prometheus reporter of flink:1.20.5-java17 with the feature job running (M08,
# 2026-12-04); the three counters are also checked against the Java sources below.
FLINK_VERIFIED = {
    "flink_taskmanager_job_task_operator_numRecordsIn",
    "flink_taskmanager_job_task_operator_numRecordsOut",
    "flink_taskmanager_job_task_operator_currentOutputWatermark",
    "flink_taskmanager_job_task_operator_late_legs",
    "flink_taskmanager_job_task_operator_duplicates_dropped",
    "flink_jobmanager_job_lastCheckpointDuration",
    "flink_jobmanager_job_lastCheckpointSize",
}
# Defined by ops/lag_exporter.py (checked by name below) and by Prometheus itself.
BUILTIN = {"up"}
PROMQL_WORDS = {
    "sum", "rate", "increase", "histogram_quantile", "max", "min", "by", "avg", "count", "le",
    "topk", "or", "on", "vector",
}  # fmt: skip
NUMBER = re.compile(r"^[0-9.]+$")


def load_generator():
    spec = importlib.util.spec_from_file_location("build_dashboard", GEN)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def exprs(doc):
    return [t["expr"] for p in doc["panels"] for t in p["targets"]]


def metric_names(expr):
    stripped = re.sub(r"\{[^}]*\}", "", expr)  # label matchers
    stripped = re.sub(r"\bby\s*\([^)]*\)", " by ", stripped)  # grouping labels
    stripped = re.sub(r"\[[^\]]*\]", "", stripped)  # ranges
    tokens = re.findall(r"[A-Za-z_][A-Za-z0-9_]*", stripped)
    return {t for t in tokens if t not in PROMQL_WORDS and not NUMBER.match(t)}


def defined_in_python() -> str:
    parts = []
    for d in ("services", "stream", "ops"):
        for f in (ROOT / d).rglob("*.py"):
            parts.append(f.read_text())
    return "\n".join(parts)


def test_committed_json_is_what_the_generator_writes():
    gen = load_generator()
    assert JSON_PATH.read_text() == gen.render("pipeline.json")
    assert DRIFT_PATH.read_text() == gen.render("drift.json")


def test_it_has_the_panels_the_milestone_lists():
    titles = " | ".join(p["title"] for p in json.loads(JSON_PATH.read_text())["panels"]).lower()
    for want in (
        "ingest rate", "dlq", "consumer lag", "flink records", "watermark lag",
        "checkpoint duration",
        "checkpoint size", "late legs", "duplicates dropped", "scorer rows", "scorer batch p99",
        "alerts per minute", "end-to-end latency", "duplicates suppressed", "model_version",
    ):  # fmt: skip
        assert want in titles, want


def test_every_panel_uses_the_provisioned_datasource_and_has_a_query():
    prov = (ROOT / "infra/compose/grafana/provisioning/datasources/prometheus.yml").read_text()
    assert "uid: prometheus" in prov
    for p in json.loads(JSON_PATH.read_text())["panels"]:
        assert p["datasource"]["uid"] == "prometheus" and p["targets"], p["title"]
        assert all(t["datasource"]["uid"] == "prometheus" for t in p["targets"])


def test_the_drift_dashboard_shows_what_the_monitor_exports():
    doc = json.loads(DRIFT_PATH.read_text())
    titles = " | ".join(p["title"] for p in doc["panels"]).lower()
    for want in ("score psi", "feature psi", "alert rate", "drift alert"):
        assert want in titles, want
    queried = " ".join(exprs(doc))
    for gauge in ("score_psi", "feature_psi", "alerts_per_1k_tx", "drift_alert"):
        assert gauge in queried
    assert doc["uid"] == "aml-drift"


def test_the_grafana_drift_rules_carry_the_two_drift_conditions_and_not_the_rate():
    rules = (ROOT / "infra/compose/grafana/provisioning/alerting/drift.yml").read_text()
    assert "params: [0.25]" in rules  # score PSI
    assert "params: [2.5]" in rules  # 3 or more features: count > 2.5
    assert "outside_range" not in rules  # the alert rate is a gauge, not a rule (D86 update 2)
    assert "alerts_per_1k" not in rules.replace("NOT a rule", "")
    assert "do not retrain" in rules.lower() or "nothing here" in rules.lower()


@pytest.mark.parametrize("path", [JSON_PATH, DRIFT_PATH])
def test_every_queried_metric_is_defined(path):
    source = defined_in_python()
    unknown = {}
    for expr in exprs(json.loads(path.read_text())):
        for name in metric_names(expr):
            base = re.sub(r"_(bucket|sum|count)$", "", name)
            if name in BUILTIN or name in FLINK_VERIFIED:
                continue
            if name.startswith("flink_"):
                unknown[name] = expr
            elif f'"{name}"' not in source and f'"{base}"' not in source:
                unknown[name] = expr
    assert not unknown, unknown


def test_the_flink_counters_exist_in_the_job_sources():
    java = "\n".join(
        f.read_text() for f in (ROOT / "stream/flink-features/src/main").rglob("*.java")
    )
    for counter in ("late_legs", "duplicates_dropped", "orphan_halves"):
        assert f'counter("{counter}")' in java


def test_prometheus_scrapes_every_target_the_dashboard_needs():
    cfg = (ROOT / "infra/compose/prometheus.yml").read_text()
    for job in (
        "flink",
        "lag",
        "scorer",
        "alerts",
        "replayer",
        "connectors_local",
        "agent",
        "redpanda",
    ):
        assert f"job_name: {job}" in cfg, job
    for target in ("flink-jobmanager:9249", "flink-taskmanager:9249", "lag-exporter:9308"):
        assert target in cfg


def test_compose_enables_the_flink_reporter_on_both_containers():
    compose = (ROOT / "infra/compose/docker-compose.yml").read_text()
    assert compose.count("metrics.reporter.prom.port: 9249") == 2
    assert compose.count("org.apache.flink.metrics.prometheus.PrometheusReporterFactory") == 2
    assert "lag-exporter:" in compose and "host.docker.internal:host-gateway" in compose
