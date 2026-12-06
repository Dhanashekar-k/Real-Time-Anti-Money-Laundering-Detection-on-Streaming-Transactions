"""The banks of the Helm charts come from config/banks.yaml (M14, P18 of the M10 pre-audit).

Offline: `helm template` only. The first test is the contract of the change: with banks A and B the
banks-derived documents (the KafkaTopics, the connector Deployments, the replayer Jobs) are what the
charts rendered before the banks were read from the registry (tests/fixtures/helm_pre_m14/, written
at commit 7894096). The others register a third bank and check that it appears everywhere with no
chart edit."""

import copy
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from ops import cloud_scale as cs
from ops import helm_banks
from stream import banks as registry_mod

pytestmark = [
    pytest.mark.unit,
    pytest.mark.skipif(shutil.which("helm") is None, reason="helm is not installed"),
]

ROOT = cs.ROOT
HELM = cs.HELM_DIR
FIXTURES = ROOT / "tests" / "fixtures"
BASELINE = FIXTURES / "helm_pre_m14"
SHA = "c" * 40
KEEP = {
    "kafka": lambda d: d["kind"] == "KafkaTopic",
    "apps": lambda d: d["kind"] == "Deployment" and d["metadata"]["name"].startswith("connector-"),
    "replayer": lambda d: True,
}


def _registry_ab() -> registry_mod.Registry:
    return registry_mod.load(FIXTURES / "banks_ab.yaml")


def _release(name: str, profile: str) -> dict:
    (r,) = [r for r in cs.load_releases(profile=profile) if r["name"] == name]
    return r


def _render(
    name: str, profile: str, registry: registry_mod.Registry, *sets: str, stage: bool = False
) -> list[dict]:
    outputs = None if profile == "kind" else {"bucket": "scale-bucket"}
    extra = list(sets)
    if profile == "kind" and name == "replayer":
        extra += ["icebergUri=postgresql+psycopg2://u@h/db", "warehouse=file:///w"]
    args = cs.helm_template_args(
        _release(name, profile), sha=SHA, registry="" if profile == "kind" else "reg.example",
        profile=profile, outputs=outputs, extra_set=extra, bank_registry=registry,
    )  # fmt: skip
    done = subprocess.run(args, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    return [d for d in yaml.safe_load_all(done.stdout) if d]


def _canon(docs: list[dict]) -> list[dict]:
    return yaml.safe_load(yaml.safe_dump(docs, sort_keys=True))


def _without_the_replayer_metrics(docs: list[dict]) -> list[dict]:
    """The baseline is the chart before M14 and is not edited. Since 2026-12-06 the replayer Job
    also serves /metrics (--metrics-port, a `metrics` port, the label a PodMonitor selects on):
    take exactly those three additions out, so this test still compares the banks."""
    docs = yaml.safe_load(yaml.safe_dump(docs))
    for d in docs:
        if d["kind"] != "Job":
            continue
        pod = d["spec"]["template"]
        pod["metadata"]["labels"].pop("aml/metrics", None)
        for c in pod["spec"]["containers"]:
            c.pop("ports", None)
            if "--metrics-port" in c["args"]:
                i = c["args"].index("--metrics-port")
                del c["args"][i : i + 2]
    return docs


def _profile_caps(profile: str) -> dict[str, int]:
    return yaml.safe_load((HELM / "profiles" / profile / "kafka.yaml").read_text())["retention"][
        "bytes"
    ]


def _two_bank_caps(profile: str) -> list[str]:
    """The retention caps the EKS profiles had before D101 (three banks changed the numbers, not
    the chart), so the baseline keeps comparing the CHART's output."""
    path = BASELINE / f"retention_{profile}.yaml"
    if not path.is_file():  # kind has no EKS caps
        return []
    return [f"retention.bytes.{k}={v}" for k, v in yaml.safe_load(path.read_text()).items()]


@pytest.mark.parametrize("profile", ["min12", "q16", "full24", "kind"])
@pytest.mark.parametrize("chart", ["kafka", "apps", "replayer"])
def test_banks_a_and_b_render_what_the_charts_rendered_before_m14(chart: str, profile: str) -> None:
    sets = _two_bank_caps(profile) if chart == "kafka" else []
    docs = [d for d in _render(chart, profile, _registry_ab(), *sets) if KEEP[chart](d)]
    want = yaml.safe_load((BASELINE / f"{profile}.{chart}.yaml").read_text())
    assert _canon(_without_the_replayer_metrics(docs)) == want


def test_the_combined_replayer_job_is_unchanged_too() -> None:
    docs = _render("replayer", "min12", _registry_ab(), "combined=true")
    want = yaml.safe_load((BASELINE / "min12.replayer-combined.yaml").read_text())
    assert _canon(_without_the_replayer_metrics(docs)) == want


def test_the_baseline_is_not_vacuous() -> None:
    topics = yaml.safe_load((BASELINE / "min12.kafka.yaml").read_text())
    assert [t["spec"]["topicName"] for t in topics][:3] == [
        "bank_a.raw",
        "bank_b.raw",
        "tx.canonical",
    ]
    jobs = yaml.safe_load((BASELINE / "min12.replayer.yaml").read_text())
    assert sorted(j["metadata"]["name"] for j in jobs if j["kind"] == "Job") == [
        "replay-r0101000000-a", "replay-r0101000000-b",
    ]  # fmt: skip


# --- a third bank ---------------------------------------------------------------------------------


def _registry_with(
    tmp_path: Path, extra: dict[str, dict], range_: dict[str, int]
) -> registry_mod.Registry:
    """A copy of the A+B registry plus banks from `extra` ({id: {topic, first, count}}). Mappings
    are copies of bank B's with the id, topic and range changed (nothing else matters here)."""
    reg = yaml.safe_load((FIXTURES / "banks_ab.yaml").read_text())
    (tmp_path / "connectors" / "banks").mkdir(parents=True)
    for src in ("bank_a", "bank_b"):
        shutil.copy(
            ROOT / "connectors" / "banks" / f"{src}.yaml", tmp_path / "connectors" / "banks"
        )
    base = yaml.safe_load((ROOT / "connectors" / "banks" / "bank_b.yaml").read_text())
    for i, (bank_id, spec) in enumerate(extra.items()):
        doc = copy.deepcopy(base)
        doc["bank_id"] = bank_id
        doc["source"]["topic"] = spec["topic"]
        doc["output"]["canonical_partitions"] = {"first": spec["first"], "count": spec["count"]}
        path = f"connectors/banks/bank_{bank_id.lower()}.yaml"
        (tmp_path / path).write_text(yaml.safe_dump(doc))
        reg["banks"][bank_id] = {
            "mapping": path, "raw_partitions": range_.get("raw", 6), "raw_retention_hours": 24,
            "connector": {"service": f"connector-{bank_id.lower()}", "metrics_port": 18103 + i},
        }  # fmt: skip
    (tmp_path / "banks.yaml").write_text(yaml.safe_dump(reg))
    return registry_mod.load(tmp_path / "banks.yaml", root=tmp_path)


@pytest.fixture
def abc(tmp_path: Path) -> registry_mod.Registry:
    return _registry_with(tmp_path, {"C": {"topic": "bank_c.raw", "first": 12, "count": 6}}, {})


@pytest.mark.parametrize("profile", ["min12", "q16", "full24", "kind"])
def test_a_registered_bank_gets_a_topic_a_connector_and_a_replayer_job(abc, profile) -> None:
    topics = {
        d["spec"]["topicName"]: d["spec"]
        for d in _render("kafka", profile, abc)
        if d["kind"] == "KafkaTopic"
    }
    assert {"bank_a.raw", "bank_b.raw", "bank_c.raw"} <= set(topics)
    assert topics["bank_c.raw"]["partitions"] == topics["bank_b.raw"]["partitions"]
    assert topics["tx.canonical"]["partitions"] == 18  # the end of bank C's range, D57
    # not unlimited on EKS: bank C has its own measured cap in the profile (D101)
    cap = topics["bank_c.raw"]["config"]["retention.bytes"]
    assert (cap == -1) if profile == "kind" else (cap == _profile_caps(profile)["bankC"] > 0)

    connectors = {
        d["metadata"]["name"]: d for d in _render("apps", profile, abc) if d["kind"] == "Deployment"
    }
    c = connectors["connector-c"]["spec"]["template"]["spec"]["containers"][0]["args"]
    assert c == ["python", "-m", "stream.connectors.run", "--bank", "C", "--metrics-port", "8000"]

    # three banks: ONE combined Job by default (D102); `combined=false` gives one Job per bank
    (one,) = [d for d in _render("replayer", profile, abc) if d["kind"] == "Job"]
    assert one["metadata"]["name"].endswith("-all")
    jobs = [d for d in _render("replayer", profile, abc, "combined=false") if d["kind"] == "Job"]
    assert sorted(j["metadata"]["name"][-1] for j in jobs) == ["a", "b", "c"]
    for j in jobs:
        args = j["spec"]["template"]["spec"]["containers"][0]["args"]
        assert args[args.index("--owners") + 1] == "3"
        assert args[args.index("--bank") + 1] == j["metadata"]["labels"]["aml/bank"]


def test_the_combined_job_of_three_banks_has_owners_and_no_bank(abc) -> None:
    (job,) = [d for d in _render("replayer", "min12", abc, "combined=true") if d["kind"] == "Job"]
    args = job["spec"]["template"]["spec"]["containers"][0]["args"]
    assert "--bank" not in args and args[args.index("--owners") + 1] == "3"


def test_a_range_that_is_not_a_multiple_of_the_raw_partitions_stops_the_render(tmp_path) -> None:
    """The connector refuses to start on it (D57); the chart says so at render time."""
    reg = _registry_with(
        tmp_path, {"C": {"topic": "bank_c.raw", "first": 12, "count": 3}}, {"raw": 3}
    )
    outputs = {"bucket": "b"}
    args = cs.helm_template_args(
        _release("kafka", "min12"), sha=SHA, registry="r", profile="min12", outputs=outputs,
        bank_registry=reg,
    )  # fmt: skip
    done = subprocess.run(args, capture_output=True, text=True)
    assert done.returncode != 0 and "not a multiple" in done.stderr


def test_a_chart_renders_nothing_without_banks() -> None:
    for chart in ("kafka", "apps", "replayer"):
        done = subprocess.run(
            ["helm", "template", "x", str(HELM / chart)], capture_output=True, text=True
        )
        assert done.returncode != 0 and "config/banks.yaml" in done.stderr, chart


def test_only_banks_a_b_c_can_be_replayed(tmp_path: Path) -> None:
    assert helm_banks.replay_owners(_registry_ab()) == 2
    reg = _registry_with(
        tmp_path,
        {"C": {"topic": "bank_c.raw", "first": 12, "count": 6},
         "D": {"topic": "bank_d.raw", "first": 18, "count": 6}},
        {},
    )  # fmt: skip
    # a 4th bank deploys (topic, connector) but the replayer cannot cut the table four ways
    assert [b["id"] for b in helm_banks.bank_values(reg)] == ["A", "B", "C", "D"]
    with pytest.raises(ValueError, match="2, 3"):
        helm_banks.replay_owners(reg)
    with pytest.raises(ValueError):
        cs.helm_install_args(
            _release("replayer", "min12"), sha=SHA, registry="r", kubeconfig=Path("/x"),
            profile="min12", bank_registry=reg,
        )  # fmt: skip


def test_replay_topics_follow_the_registry(abc) -> None:
    assert helm_banks.replay_topics(_registry_ab()) == (
        "bank_a.raw", "bank_b.raw", "tx.canonical", "tx.features", "tx.scores", "tx.late", "tx.dlq",
    )  # fmt: skip
    assert helm_banks.replay_topics(abc)[:3] == ("bank_a.raw", "bank_b.raw", "bank_c.raw")


def test_the_releases_that_name_banks_are_marked() -> None:
    marked = {r["name"] for r in cs.load_releases() if r.get("banks")}
    assert marked == {"kafka", "apps", "replayer"}


def test_no_template_names_a_bank() -> None:
    """P18: the charts' templates and the two-bank defaults are gone."""
    bad = re.compile(r"bank_[a-z]\.raw|\"[A-C]\"|\bbank[A-C]\b|connector-[abc]\b|\[A, B\]")
    for path in HELM.glob("*/templates/*"):
        for n, line in enumerate(path.read_text().splitlines(), 1):
            if bad.search(line) and not line.lstrip().startswith(("#", "{{-/*", "{{- /*")):
                pytest.fail(f"{path.relative_to(ROOT)}:{n} names a bank: {line.strip()}")
    for chart in ("apps", "kafka", "replayer"):
        values = yaml.safe_load((HELM / chart / "values.yaml").read_text())
        assert values["banks"] == []


@pytest.mark.parametrize("profile", ["min12", "q16", "full24"])
def test_a_fourth_bank_gets_the_largest_cap_never_unlimited(tmp_path: Path, profile: str) -> None:
    reg = _registry_with(
        tmp_path,
        {
            "C": {"topic": "bank_c.raw", "first": 12, "count": 6},
            "D": {"topic": "bank_d.raw", "first": 18, "count": 6},
        },
        {},
    )
    topics = {
        d["spec"]["topicName"]: d["spec"]
        for d in _render("kafka", profile, reg)
        if d["kind"] == "KafkaTopic"
    }
    caps = _profile_caps(profile)
    assert topics["bank_d.raw"]["config"]["retention.bytes"] == caps["bankDefault"]
    assert caps["bankDefault"] == max(caps["bankA"], caps["bankB"], caps["bankC"])
    assert topics["tx.canonical"]["partitions"] == 24


def test_the_default_replay_of_two_banks_stays_one_job_per_bank() -> None:
    jobs = [d for d in _render("replayer", "min12", _registry_ab()) if d["kind"] == "Job"]
    assert sorted(j["metadata"]["name"][-1] for j in jobs) == ["a", "b"]
