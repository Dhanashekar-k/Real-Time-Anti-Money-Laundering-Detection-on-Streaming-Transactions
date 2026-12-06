"""The whole system as Helm releases (M14): the draft worker, the drift monitor, the review API and
UI, and the monitoring that watches them. Offline (`helm template`); a render is not an install, so
nothing here proves a Pod starts (the kind rehearsal does)."""

import json
import re
import shutil
import subprocess

import pytest
import yaml

from ops import cloud_scale as cs
from ops import helm_banks
from stream import banks as registry_mod

pytestmark = [
    pytest.mark.unit,
    pytest.mark.skipif(shutil.which("helm") is None, reason="helm is not installed"),
]

HELM = cs.HELM_DIR
SHA = "d" * 40
EKS = ["min12", "q16", "full24"]
ALL = [*EKS, "kind"]
DASHBOARDS = cs.ROOT / "infra" / "compose" / "grafana" / "dashboards"


def _helm_args(name: str, profile: str, *sets: str) -> list[str]:
    (rel,) = [r for r in cs.load_releases(profile=profile) if r["name"] == name]
    if profile == "kind" and name == "replayer":
        sets = (*sets, "icebergUri=postgresql+psycopg2://u@h/db", "warehouse=file:///w")
    return cs.helm_template_args(
        rel, sha=SHA, registry="" if profile == "kind" else "reg.example", profile=profile,
        outputs=None if profile == "kind" else {"bucket": "b"}, extra_set=list(sets),
    )  # fmt: skip


def _render(name: str, profile: str, *sets: str) -> list[dict]:
    args = _helm_args(name, profile, *sets)
    done = subprocess.run(args, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    return [d for d in yaml.safe_load_all(done.stdout) if d]


def _by(docs: list[dict], kind: str) -> dict[str, dict]:
    return {d["metadata"]["name"]: d for d in docs if d["kind"] == kind}


def _container(dep: dict) -> dict:
    return dep["spec"]["template"]["spec"]["containers"][0]


# --- the draft worker -------------------------------------------------------


@pytest.mark.parametrize("profile", EKS)
def test_the_draft_worker_is_capped_at_fifty_cents_and_the_cap_survives_a_restart(profile) -> None:
    agent = _by(_render("apps", profile), "Deployment")["agent"]
    args = _container(agent)["args"]
    assert args[args.index("--max-usd") + 1] == "0.50"
    assert "--count-stored-spend" in args  # a restarted Pod does not get a fresh allowance
    assert args[args.index("--workers") + 1] == "1"
    assert {"--enable", "--spend", "--follow"} <= set(args)
    assert agent["spec"]["strategy"] == {"type": "Recreate"}  # never two workers on one budget
    assert agent["spec"]["replicas"] == 1


@pytest.mark.parametrize("profile", EKS)
def test_the_key_comes_from_a_kubernetes_secret_and_nowhere_else(profile) -> None:
    docs = _render("apps", profile)
    env = {e["name"]: e for e in _container(_by(docs, "Deployment")["agent"])["env"]}
    key = env["AML_ANTHROPIC_API_KEY"]
    assert "value" not in key  # no literal, no default
    ref = key["valueFrom"]["secretKeyRef"]
    assert ref == {"name": "anthropic-api-key", "key": "AML_ANTHROPIC_API_KEY"}
    assert not ref.get("optional")  # the Pod cannot start without the Secret
    # the Secret is made by `make cloud-llm-secret`, never by a chart
    for name in ("apps", "review", "dashboards", "postgres", "mlflow"):
        for d in _render(name, profile):
            assert not (d["kind"] == "Secret" and "anthropic" in d["metadata"]["name"].lower())
    # the app's own variable is the only one of its kind in any release (CLAUDE.md rule 6)
    named = set(re.findall(r'"name": "([A-Z_]*ANTHROPIC[A-Z_]*)"', json.dumps(docs)))
    assert named == {"AML_ANTHROPIC_API_KEY"}


def test_the_worker_needs_a_budget_to_render() -> None:
    (rel,) = [r for r in cs.load_releases(profile="min12") if r["name"] == "apps"]
    args = cs.helm_template_args(
        rel, sha=SHA, registry="r", profile="min12", outputs={"bucket": "b"},
        extra_set=["agent.maxUsd="],
    )  # fmt: skip
    done = subprocess.run(args, capture_output=True, text=True)
    assert done.returncode != 0 and "agent.maxUsd is required" in done.stderr


def test_the_worker_reads_glue_with_its_own_service_account() -> None:
    docs = _render("apps", "min12")
    agent = _by(docs, "Deployment")["agent"]
    assert agent["spec"]["template"]["spec"]["serviceAccountName"] == "agent"
    assert "agent" in _by(docs, "ServiceAccount")  # terraform's service_accounts.agent names it
    env = {e["name"]: e.get("value") for e in _container(agent)["env"]}
    assert env["AML_CATALOG"] == "glue" and env["AWS_REGION"] == "us-east-2"
    tf = (cs.TF_SCALE / "variables.tf").read_text()
    assert 'agent    = { namespace = "aml", name = "agent" }' in tf


def test_kind_runs_the_worker_on_the_local_catalog_and_still_waits_for_the_key() -> None:
    """Owner's decision 2026-12-06: the worker is on in the rehearsal. It reads the lake through the
    local Postgres catalog (not Glue), and its key is the same non-optional Secret as on EKS."""
    agent = _by(_render("apps", "kind"), "Deployment")["agent"]
    spec = agent["spec"]["template"]["spec"]
    c = spec["containers"][0]
    env = {e["name"]: e for e in c["env"]}
    assert env["AML_CATALOG"]["value"] == "jdbc"
    assert env["AML_ICEBERG_URI"]["value"].startswith("postgresql+psycopg2://")
    assert env["AML_WAREHOUSE"]["value"].startswith("file://")
    ref = env["AML_ANTHROPIC_API_KEY"]["valueFrom"]["secretKeyRef"]
    assert ref == {"name": "anthropic-api-key", "key": "AML_ANTHROPIC_API_KEY"}  # not optional
    assert [v["name"] for v in spec["volumes"]] == ["warehouse"]
    assert c["volumeMounts"][0]["readOnly"] is True
    assert c["args"][c["args"].index("--max-usd") + 1] == "0.50"
    assert agent["spec"]["replicas"] == 1


@pytest.mark.parametrize("profile", ["min12", "q16", "full24"])
def test_the_eks_worker_has_no_host_path_and_reads_glue(profile) -> None:
    spec = _by(_render("apps", profile), "Deployment")["agent"]["spec"]["template"]["spec"]
    assert "volumes" not in spec and "volumeMounts" not in spec["containers"][0]
    env = {e["name"]: e.get("value") for e in spec["containers"][0]["env"]}
    assert env["AML_CATALOG"] == "glue" and "AML_ICEBERG_URI" not in env


@pytest.mark.parametrize("profile", ALL)
@pytest.mark.parametrize("replicas", [0, 2, 3])
def test_the_chart_refuses_any_worker_count_but_one(profile, replicas) -> None:
    args = _helm_args("apps", profile) + ["--set", f"agent.replicas={replicas}"]
    done = subprocess.run(args, capture_output=True, text=True)
    assert done.returncode != 0 and "agent.replicas" in done.stderr and "ONE Pod" in done.stderr


# --- the drift monitor ------------------------------------------------------


@pytest.mark.parametrize("profile", ALL)
def test_the_drift_monitor_is_one_consumer_with_the_service_role_only(profile) -> None:
    drift = _by(_render("apps", profile), "Deployment")["drift"]
    c = _container(drift)
    assert drift["spec"]["strategy"] == {"type": "Recreate"} and drift["spec"]["replicas"] == 1
    assert c["args"][:3] == ["python", "-m", "services.drift.main"]
    names = {e["name"] for e in c["env"]}
    assert {"AML_KAFKA_BROKERS", "AML_SCHEMA_REGISTRY", "AML_SERVICE_DB_PASSWORD"} <= names
    assert "AML_ANTHROPIC_API_KEY" not in names and "AML_API_DB_PASSWORD" not in names


# --- the review API and UI --------------------------------------------------


@pytest.mark.parametrize("profile", ALL)
def test_the_api_has_the_api_role_password_and_no_other(profile) -> None:
    """CLAUDE.md rule 11: aml_api only (through tenant_tx, which the code enforces); the Pod is not
    even given another role's password."""
    docs = _render("review", profile)
    c = _container(_by(docs, "Deployment")["api"])
    secrets = [
        e["valueFrom"]["secretKeyRef"] for e in c["env"] if "secretKeyRef" in e.get("valueFrom", {})
    ]
    assert secrets == [{"name": "postgres-credentials", "key": "aml_api"}]
    assert {e["name"] for e in c["env"]} == {
        "AML_DB_HOST", "AML_DB_PORT", "AML_DB_NAME", "AML_API_DB_PASSWORD",
    }  # fmt: skip
    assert c["args"][:3] == ["python", "-m", "services.api.main"]
    text = json.dumps(docs)
    assert "aml_service" not in text and "AML_SERVICE_DB_PASSWORD" not in text


@pytest.mark.parametrize("profile", ALL)
def test_the_ui_proxies_to_the_api_service_and_both_are_clusterip(profile) -> None:
    docs = _render("review", profile)
    services = _by(docs, "Service")
    assert set(services) == {"api", "ui"}
    for svc in services.values():
        assert svc["spec"]["type"] == "ClusterIP"  # rule 5: no LoadBalancer, no NodePort
    ui = _container(_by(docs, "Deployment")["ui"])
    assert {e["name"]: e["value"] for e in ui["env"]}["API_UPSTREAM"] == "http://api:8000"
    assert ui["image"].endswith(f"stream-aml/ui:{SHA}")


def test_the_ui_image_forwards_api_with_the_prefix_stripped_like_the_dev_server() -> None:
    conf = (cs.ROOT / "infra" / "docker" / "ui" / "default.conf.template").read_text()
    assert "location /api/" in conf and "proxy_pass ${API_UPSTREAM}/;" in conf  # the slash strips
    assert "listen 8080;" in conf
    vite = (cs.ROOT / "web" / "vite.config.ts").read_text()
    assert 'path.replace(/^\\/api/, "")' in vite


# --- monitoring -------------------------------------------------------------


@pytest.mark.parametrize("profile", ALL)
def test_every_profile_has_prometheus_grafana_and_the_dashboards(profile) -> None:
    names = [r["name"] for r in cs.load_releases(profile=profile, stage="deploy")]
    assert names.index("monitoring") < names.index("dashboards")
    # the PodMonitors need the operator's CRDs: monitoring comes before every release that has one
    for n in ("kafka", "apps", "review"):
        assert names.index("monitoring") < names.index(n)


@pytest.mark.parametrize("profile", ALL)
def test_the_dashboards_are_the_repos_own_json_files(profile) -> None:
    cms = _by(_render("dashboards", profile), "ConfigMap")
    assert set(cms) == {"aml-dashboard-pipeline", "aml-dashboard-drift"}
    for name, cm in cms.items():
        assert cm["metadata"]["labels"] == {"grafana_dashboard": "1"}
        short = name.removeprefix("aml-dashboard-")
        got = json.loads(cm["data"][f"{short}.json"])
        assert got == json.loads((DASHBOARDS / f"{short}.json").read_text())


def test_the_dashboards_datasource_uid_is_the_one_grafana_is_given() -> None:
    mon = yaml.safe_load((HELM / "common" / "monitoring.yaml").read_text())
    uid = mon["grafana"]["sidecar"]["datasources"]["uid"]
    for f in ("pipeline", "drift"):
        assert f'"uid": "{uid}"' in (DASHBOARDS / f"{f}.json").read_text()
    assert mon["grafana"]["sidecar"]["dashboards"]["label"] == "grafana_dashboard"
    assert mon["grafana"]["defaultDashboardsEnabled"] is False


@pytest.mark.parametrize("profile", ALL)
def test_the_job_labels_are_the_ones_the_dashboards_select_on(profile) -> None:
    pm = _by(_render("apps", profile), "PodMonitor")
    (ep,) = pm["aml-apps"]["spec"]["podMetricsEndpoints"]
    first, second = ep["relabelings"]
    assert first["targetLabel"] == "job"
    assert first["sourceLabels"] == ["__meta_kubernetes_pod_label_app_kubernetes_io_name"]
    # connector-a, connector-b, ... all become `connectors` (the dashboard: job=~"connectors.*")
    assert second["regex"] == "connector-.*" and second["replacement"] == "connectors"
    dash = (DASHBOARDS / "pipeline.json").read_text()
    for job in ("scorer", "replayer"):
        assert f'job=\\"{job}\\"' in dash
    assert 'job=~\\"connectors.*\\"' in dash
    (ep,) = pm["aml-flink"]["spec"]["podMetricsEndpoints"]
    assert ep["relabelings"] == [{"targetLabel": "job", "replacement": "flink"}]


def test_the_kafka_exporter_lag_is_grouped_by_the_label_the_dashboard_uses() -> None:
    pm = _by(_render("kafka", "min12"), "PodMonitor")["aml-kafka-exporter"]
    (ep,) = pm["spec"]["podMetricsEndpoints"]
    assert ep["metricRelabelings"] == [{"sourceLabels": ["consumergroup"], "targetLabel": "group"}]
    assert "sum by (group)(kafka_consumergroup_lag)" in (DASHBOARDS / "pipeline.json").read_text()


# --- images -----------------------------------------------------------------


@pytest.mark.parametrize("profile", ALL)
def test_every_image_a_release_asks_for_is_in_the_image_list(profile) -> None:
    listed = {i["name"] for i in cs.load_images()}
    used: set[str] = set()
    for r in cs.load_releases(profile=profile):
        chart = str(r["chart"])
        if "/" in chart or not (HELM / chart / "Chart.yaml").is_file():
            continue
        text = json.dumps(_render(r["name"], profile))
        used |= set(re.findall(r"stream-aml/([a-z-]+):", text))
    assert used <= listed, used - listed
    # and no listed image is dead: some release asks for every one of them
    if profile == "min12":
        assert listed == used, listed - used


def test_the_new_images_are_in_the_list_and_in_ecr() -> None:
    listed = {i["name"] for i in cs.load_images()}
    assert {"agent", "api", "ui", "drift"} <= listed
    ecr = (cs.TF_SCALE / "ecr.tf").read_text()
    for name in listed:
        assert f'"{name}"' in ecr, name
        assert (cs.ROOT / "infra" / "docker" / name / "Dockerfile").is_file()


def test_the_dockerfiles_copy_only_what_the_dockerignore_allows() -> None:
    """The allow-list `.dockerignore` hides everything else: a COPY of a path it does not allow
    fails the build, which would be found only minutes into `make cloud-images-build`."""
    allowed = [
        line[1:].strip().rstrip("/")
        for line in (cs.ROOT / ".dockerignore").read_text().splitlines()
        if line.startswith("!")
    ]

    def ok(path: str) -> bool:
        path = path.rstrip("/")
        return any(path == a or path.startswith(a + "/") for a in allowed)

    for name in ("agent", "api", "drift", "ui"):
        for line in (cs.ROOT / "infra" / "docker" / name / "Dockerfile").read_text().splitlines():
            if not line.startswith("COPY ") or "--from=" in line:
                continue
            *sources, _dest = line.removeprefix("COPY ").split()
            for src in sources:
                assert ok(src), f"{name}: COPY {src} is not allowed by .dockerignore"


def test_the_banks_the_charts_get_are_the_registrys() -> None:
    assert [b["id"] for b in helm_banks.bank_values()] == list(registry_mod.load().banks)


@pytest.mark.parametrize("profile", ALL)
def test_the_chart_refuses_a_worker_budget_above_one_dollar(profile) -> None:
    args = _helm_args("apps", profile) + ["--set-string", "agent.maxUsd=1.50"]
    done = subprocess.run(args, capture_output=True, text=True)
    assert done.returncode != 0 and "agent.maxUsd" in done.stderr and "1.00" in done.stderr
    ok = subprocess.run(_helm_args("apps", profile) + ["--set-string", "agent.maxUsd=1.00"],
                        capture_output=True, text=True)  # fmt: skip
    assert ok.returncode == 0, ok.stderr


def test_the_flink_operator_webhook_has_a_request_and_the_capacity_check_counts_it() -> None:
    from ops import capacity

    op = capacity.upstream_pods("min12")
    (flink,) = [p for p in op if p.name == "flink operator"]
    assert flink.memory_mi == 768 + 448  # the operator container plus the webhook (D103)


@pytest.mark.parametrize("profile", ["min12", "q16"])
def test_grafana_is_not_on_the_system_node_of_the_small_profiles(profile) -> None:
    import yaml as _y

    vals = _y.safe_load(
        (cs.ROOT / "infra" / "helm" / "profiles" / profile / "monitoring.yaml").read_text()
    )
    assert vals["grafana"]["nodeSelector"] == {"group": "apps"}
    assert vals["prometheus"]["prometheusSpec"]["nodeSelector"] == {"group": "system"}


@pytest.mark.parametrize("profile", ALL)
def test_the_replayer_serves_metrics_and_prometheus_watches_for_it(profile) -> None:
    """`replayer_event_time_ms` was never scraped on kind (2026-12-06): the Job had no
    --metrics-port, no port and no PodMonitor, so the watermark-lag panel had no data."""
    sets = ("banks[0].id=A", "banks[1].id=B", "banks[2].id=C", "combined=true")
    (job,) = [d for d in _render("replayer", profile, *sets) if d["kind"] == "Job"]
    pod = job["spec"]["template"]
    c = pod["spec"]["containers"][0]
    port = c["args"][c["args"].index("--metrics-port") + 1]
    assert c["ports"] == [{"name": "metrics", "containerPort": int(port)}]
    label = pod["metadata"]["labels"]["aml/metrics"]
    mon = _by(_render("apps", profile), "PodMonitor")["aml-replayer"]["spec"]
    assert mon["selector"]["matchLabels"] == {"aml/metrics": label}
    assert mon["podMetricsEndpoints"][0]["port"] == "metrics"
    assert mon["podMetricsEndpoints"][0]["relabelings"] == [
        {"targetLabel": "job", "replacement": "replayer"}  # the dashboard selects job="replayer"
    ]


def test_the_dlq_panel_reads_zero_when_nothing_was_rejected() -> None:
    doc = json.loads((DASHBOARDS / "pipeline.json").read_text())
    (panel,) = [p for p in doc["panels"] if p["title"] == "DLQ rate"]
    assert any("or on() vector(0)" in t["expr"] for t in panel["targets"])
