"""The Helm charts of the scale replay (M09 Part B), rendered offline with `helm template` for every
profile. No cluster, no AWS; the upstream charts (cert-manager, Strimzi, the Flink operator,
kube-prometheus-stack) are not fetched, only our own are rendered. A render is not an install:
the custom resources are not validated against their CRDs here (the kind rehearsal does that)."""

import hashlib
import json
import re
import shutil
import subprocess

import pytest
import yaml

from ops import cloud_scale as cs
from ops import helm_banks

pytestmark = [
    pytest.mark.unit,
    pytest.mark.skipif(shutil.which("helm") is None, reason="helm is not installed"),
]

HELM = cs.HELM_DIR
PROFILES = ["min12", "q16", "full24", "kind"]
SHA = "c" * 40


def _local(profile: str) -> list[dict]:
    out = []
    for r in cs.load_releases(profile=profile):
        chart = str(r["chart"])
        if "/" not in chart and (HELM / chart / "Chart.yaml").is_file():
            out.append(r)
    return out


def _template_args(release: dict, profile: str) -> list[str]:
    outputs = None if profile == "kind" else {"bucket": "scale-bucket"}
    args = cs.helm_template_args(
        release, sha=SHA, registry="" if profile == "kind" else "reg.example",
        profile=profile, outputs=outputs,
    )  # fmt: skip
    if profile == "kind" and release["name"] == "replayer":
        args += ["--set", "icebergUri=postgresql+psycopg2://u@h/db", "--set", "warehouse=file:///w"]
    return args


def _docs(args: list[str]) -> list[dict]:
    done = subprocess.run(args, capture_output=True, text=True)
    assert done.returncode == 0, f"{' '.join(args[:5])}\n{done.stderr}"
    return [d for d in yaml.safe_load_all(done.stdout) if d]


@pytest.mark.parametrize("profile", PROFILES)
def test_every_local_release_renders_for_the_profile(profile: str) -> None:
    for r in _local(profile):
        docs = _docs(_template_args(r, profile))
        assert docs, r["name"]


@pytest.mark.parametrize("chart", sorted(p.parent.name for p in HELM.glob("*/Chart.yaml")))
def test_helm_lint_is_clean(chart: str) -> None:
    done = subprocess.run(
        [
            "helm",
            "lint",
            str(HELM / chart),
            "--set",
            "schemaSql=select 1;",
            "--set-json",
            helm_banks.set_json(),
        ],  # fmt: skip
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stdout + done.stderr


def test_no_chart_asks_for_a_load_balancer_or_a_node_port() -> None:
    for path in HELM.rglob("*.y*ml"):
        text = path.read_text()
        assert not re.search(r"type:\s*(LoadBalancer|NodePort)", text), path


def _kafka(profile: str) -> tuple[dict, dict]:
    (rel,) = [r for r in _local(profile) if r["name"] == "kafka"]
    docs = _docs(_template_args(rel, profile))
    (k,) = [d for d in docs if d["kind"] == "Kafka"]
    (pool,) = [d for d in docs if d["kind"] == "KafkaNodePool"]
    return k, pool


@pytest.mark.parametrize("profile", ["min12", "q16", "full24", "kind"])
def test_kafka_matches_the_profile_table(profile: str) -> None:
    k, pool = _kafka(profile)
    want = cs.PROFILE_PLATFORM.get(profile) or {
        "kafka_replicas": 1, "replication_factor": 1, "min_isr": 1,
    }  # fmt: skip
    assert pool["spec"]["replicas"] == want["kafka_replicas"]
    cfg = k["spec"]["kafka"]["config"]
    assert cfg["default.replication.factor"] == want["replication_factor"]
    assert cfg["min.insync.replicas"] == want["min_isr"]
    assert cfg["transaction.state.log.min.isr"] == want["min_isr"]
    # rule 5: the claim goes with the cluster
    assert pool["spec"]["storage"]["volumes"][0]["deleteClaim"] is True
    assert k["spec"]["kafka"]["listeners"][0]["type"] == "internal"


@pytest.mark.parametrize("profile", ["min12", "q16", "full24"])
def test_partitions_follow_the_consumers_and_topics_follow_the_replication(profile) -> None:
    (rel,) = [r for r in _local(profile) if r["name"] == "kafka"]
    topics = {
        d["spec"]["topicName"]: d["spec"]
        for d in _docs(_template_args(rel, profile))
        if d["kind"] == "KafkaTopic"
    }
    par = cs.PROFILE_PLATFORM[profile]["flink_parallelism"]
    # tx.canonical is fixed by the connectors' bank ranges (D57), the others follow the job
    from stream import banks

    assert topics["tx.canonical"]["partitions"] == banks.load().canonical_partitions()  # 18 with C
    assert topics["tx.features"]["partitions"] == par
    assert {t["replicas"] for t in topics.values()} == {
        cs.PROFILE_PLATFORM[profile]["replication_factor"]
    }
    assert set(topics) == {
        *(b.raw_topic for b in banks.load().banks.values()),
        "tx.canonical", "tx.features", "tx.scores", "tx.late", "tx.dlq",
    }  # fmt: skip
    (fj,) = [r for r in _local(profile) if r["name"] == "flink-job"]
    (fd,) = [d for d in _docs(_template_args(fj, profile)) if d["kind"] == "FlinkDeployment"]
    assert fd["spec"]["job"]["parallelism"] == par
    slots = int(fd["spec"]["flinkConfiguration"]["taskmanager.numberOfTaskSlots"])
    assert par % slots == 0


def _known_job_flags() -> set[str]:
    java = cs.ROOT / "stream/flink-features/src/main/java/com/streamaml/features/JobConfig.java"
    body = re.search(r"KNOWN = Set\.of\((.*?)\);", java.read_text(), re.S).group(1)
    return set(re.findall(r'"([a-z-]+)"', body))


def test_the_flink_job_args_name_only_flags_that_jobconfig_knows() -> None:
    known = _known_job_flags()
    (fj,) = [r for r in _local("min12") if r["name"] == "flink-job"]
    (fd,) = [d for d in _docs(_template_args(fj, "min12")) if d["kind"] == "FlinkDeployment"]
    flags = [a[2:] for a in fd["spec"]["job"]["args"] if a.startswith("--")]
    assert set(flags) <= known and {"bootstrap", "registry", "run-id", "checkpoint-dir"} <= set(
        flags
    )
    assert fd["spec"]["flinkVersion"] == "v1_20"
    ckpt = fd["spec"]["job"]["args"][fd["spec"]["job"]["args"].index("--checkpoint-dir") + 1]
    assert ckpt.startswith("s3://scale-bucket/checkpoints/")


def test_kind_checkpoints_stay_local_and_eks_ones_go_to_the_scale_bucket() -> None:
    (fj,) = [r for r in _local("kind") if r["name"] == "flink-job"]
    (fd,) = [d for d in _docs(_template_args(fj, "kind")) if d["kind"] == "FlinkDeployment"]
    args = fd["spec"]["job"]["args"]
    assert args[args.index("--checkpoint-dir") + 1] == "file:///flink-checkpoints"


def test_the_apps_use_the_services_pod_identity_and_mount_the_attestation() -> None:
    (rel,) = [r for r in _local("min12") if r["name"] == "apps"]
    docs = _docs(_template_args(rel, "min12"))
    deployments = {d["metadata"]["name"]: d for d in docs if d["kind"] == "Deployment"}
    # M14 added the case-draft worker and the drift monitor to this release
    from stream import banks

    assert set(deployments) == {
        *(b.service for b in banks.load().banks.values()), "scorer", "alerts", "agent", "drift",
    }  # fmt: skip
    scorer = deployments["scorer"]["spec"]["template"]["spec"]
    c = scorer["containers"][0]
    assert "--attestation" in c["args"] and "--allow-unattested" not in c["args"]
    assert {e["name"] for e in c["env"]} >= {
        "MLFLOW_TRACKING_URI", "AML_SERVICE_DB_PASSWORD", "AML_METRICS_ADDR", "AML_KAFKA_BROKERS",
    }  # fmt: skip
    assert scorer["volumes"][0]["configMap"]["name"] == "scorer-attestation"
    assert c["image"] == f"reg.example/stream-aml/scorer:{SHA}"
    for d in deployments.values():
        assert d["spec"]["template"]["spec"]["nodeSelector"] == {"group": "apps"}


def test_the_service_accounts_match_what_terraform_associates() -> None:
    sas = {}
    for name, chart_sa in (("mlflow", "mlflow"), ("replayer", "replayer")):
        (rel,) = [r for r in _local("min12") if r["name"] == name]
        sas[name] = {
            d["metadata"]["name"]
            for d in _docs(_template_args(rel, "min12"))
            if d["kind"] == "ServiceAccount"
        }
        assert chart_sa in sas[name]
    tf = (cs.TF_SCALE / "variables.tf").read_text()
    for wl in ("flink", "replayer", "mlflow"):
        assert re.search(rf'{wl}\s*=\s*\{{\s*namespace = "aml", name = "{wl}"', tf)
    # the operator chart creates `flink` in aml (jobServiceAccount.name default), see values
    (fj,) = [r for r in _local("min12") if r["name"] == "flink-job"]
    (fd,) = [d for d in _docs(_template_args(fj, "min12")) if d["kind"] == "FlinkDeployment"]
    assert fd["spec"]["serviceAccount"] == "flink"


def test_the_replayer_reads_glue_on_eks_and_the_local_catalog_on_kind() -> None:
    (rel,) = [r for r in _local("min12") if r["name"] == "replayer"]
    job = next(d for d in _docs(_template_args(rel, "min12")) if d["kind"] == "Job")
    args = job["spec"]["template"]["spec"]["containers"][0]["args"]
    assert args[args.index("--catalog") + 1] == "glue" and "--warehouse" not in args
    (rel,) = [r for r in _local("kind") if r["name"] == "replayer"]
    job = next(d for d in _docs(_template_args(rel, "kind")) if d["kind"] == "Job")
    args = job["spec"]["template"]["spec"]["containers"][0]["args"]
    assert args[args.index("--catalog") + 1] == "jdbc" and "--warehouse" in args
    assert job["spec"]["backoffLimit"] == 0


def test_replay_is_not_installed_by_deploy() -> None:
    names = [r["name"] for r in cs.load_releases(profile="min12", stage="deploy")]
    assert "replayer" not in names and "apps" in names
    assert [r["name"] for r in cs.load_releases(profile="min12", stage="replay")] == ["replayer"]
    # M14: the whole system runs on kind too, with monitoring (a small Prometheus and Grafana)
    assert {"monitoring", "dashboards", "review"} <= {
        r["name"] for r in cs.load_releases(profile="kind")
    }
    assert "storage" not in [r["name"] for r in cs.load_releases(profile="kind")]


def test_the_thresholds_seed_is_the_committed_export_and_its_hash_matches() -> None:
    files = HELM / "postgres" / "files"
    csv = (files / "bank_thresholds.csv").read_bytes()
    want, name = (files / "bank_thresholds.csv.sha256").read_text().split()
    assert name == "bank_thresholds.csv" and hashlib.sha256(csv).hexdigest() == want
    lines = csv.decode().strip().splitlines()
    assert lines[0].startswith("bank_id,threshold_version,model_version,threshold")
    assert len(lines) == 3 and all(",3," in ln for ln in lines[1:])  # banks A and B, model v3


def test_releases_install_in_a_safe_order() -> None:
    names = [r["name"] for r in cs.load_releases()]
    order = {n: i for i, n in enumerate(names)}
    assert order["cert-manager"] < order["flink-operator"] < order["flink-job"]
    assert order["strimzi"] < order["kafka"] < order["schema-registry"] < order["mlflow"]
    assert order["postgres"] < order["mlflow"] < order["apps"] < order["replayer"]
    assert order["storage"] < order["postgres"] and order["storage"] < order["kafka"]
    assert json.dumps(names)  # plain list of names


def test_the_min12_system_node_fits_by_requests() -> None:
    from ops import node_budget

    doc = node_budget.system_node("min12")
    names = {r["what"] for r in doc["rows"]}
    assert {"postgres/postgres", "schema-registry/schema-registry", "mlflow/mlflow"} <= names
    assert {"strimzi operator", "flink operator", "prometheus"} <= names
    assert not doc["over_committed"], doc["committed_percent"]
    assert doc["committed_percent"]["cpu"] < 95  # a margin: the allocatable figure is an estimate


def test_every_statefulset_deletes_its_volume_claims_and_every_replay_job_has_a_deadline() -> None:
    seen = 0
    for profile in ("min12", "kind"):
        for r in _local(profile):
            for d in _docs(_template_args(r, profile)):
                if d["kind"] == "StatefulSet":
                    seen += 1
                    policy = d["spec"]["persistentVolumeClaimRetentionPolicy"]
                    assert policy["whenDeleted"] == "Delete", r["name"]
                if d["kind"] == "Job" and r["name"] == "replayer":
                    assert d["spec"]["activeDeadlineSeconds"] > 0
    assert seen >= 2  # postgres, once per profile


def test_the_cloud_profiles_checkpoint_every_30_seconds_and_kind_every_5() -> None:
    for profile, want in (("min12", 30000), ("q16", 30000), ("full24", 30000), ("kind", 5000)):
        (fj,) = [r for r in _local(profile) if r["name"] == "flink-job"]
        (fd,) = [d for d in _docs(_template_args(fj, profile)) if d["kind"] == "FlinkDeployment"]
        args = fd["spec"]["job"]["args"]
        assert args[args.index("--checkpoint-ms") + 1] == str(want), profile


def test_kind_flink_pods_get_a_writable_checkpoint_directory_and_eks_ones_none() -> None:
    for profile, expect in (("kind", True), ("min12", False)):
        (fj,) = [r for r in _local(profile) if r["name"] == "flink-job"]
        (fd,) = [d for d in _docs(_template_args(fj, profile)) if d["kind"] == "FlinkDeployment"]
        pod = fd["spec"]["podTemplate"]["spec"]
        assert bool(pod.get("volumes")) is expect
        if expect:
            assert pod["containers"][0]["volumeMounts"][0]["mountPath"] == "/flink-checkpoints"


def test_every_bank_range_fits_the_canonical_topic_and_the_raw_topics_divide_it() -> None:
    cfg = {
        b: yaml.safe_load((cs.ROOT / f"connectors/banks/bank_{b}.yaml").read_text()) for b in "ab"
    }
    ends = []
    for b, doc in cfg.items():
        rng = doc["output"]["canonical_partitions"] if "output" in doc else None
        if rng is None:  # find it wherever the config keeps it
            rng = next(v for k, v in _walk(doc) if k == "canonical_partitions")
        ends.append(rng["first"] + rng["count"])
        for profile in ("min12", "q16", "full24", "kind"):
            (rel,) = [r for r in _local(profile) if r["name"] == "kafka"]
            topics = {
                d["spec"]["topicName"]: d["spec"]
                for d in _docs(_template_args(rel, profile))
                if d["kind"] == "KafkaTopic"
            }
            assert rng["first"] + rng["count"] <= topics["tx.canonical"]["partitions"], profile
            assert rng["count"] % topics[f"bank_{b}.raw"]["partitions"] == 0, profile


def _walk(node, key=""):
    if isinstance(node, dict):
        for k, v in node.items():
            yield k, v
            yield from _walk(v, k)


# --- topic retention (D83): no time limit anywhere; a size cap bounds every EKS volume ------------


def _topic_specs(profile: str) -> dict[str, dict]:
    (rel,) = [r for r in _local(profile) if r["name"] == "kafka"]
    return {
        d["spec"]["topicName"]: d["spec"]
        for d in _docs(_template_args(rel, profile))
        if d["kind"] == "KafkaTopic"
    }


@pytest.mark.parametrize("profile", ["min12", "q16", "full24", "kind"])
def test_no_profile_deletes_records_by_age(profile: str) -> None:
    """Replayed records carry 2022 event time as their Kafka timestamp: any retention.ms deletes
    them while the replay runs (kind run 1). Every topic, every profile: -1."""
    topics = _topic_specs(profile)
    assert topics
    for name, spec in topics.items():
        assert int(spec["config"]["retention.ms"]) == -1, f"{profile} {name}"
        assert int(spec["config"]["segment.bytes"]) == 268435456


@pytest.mark.parametrize("profile", ["min12", "q16", "full24"])
def test_every_eks_topic_has_a_size_cap_that_fits_the_volume(profile: str) -> None:
    from ops import kafka_disk_budget as kb

    topics = _topic_specs(profile)
    k = kb.profile_kafka(profile)
    volume = kb.gib_of(k["storage"]["size"])
    seg = kb.SEGMENT_BYTES
    caps = {n: int(s["config"]["retention.bytes"]) for n, s in topics.items()}
    assert all(c > 0 for c in caps.values()), f"{profile}: an EKS topic is unbounded: {caps}"
    # every broker holds one replica of every partition (replicas == RF), each up to cap + a segment
    worst = sum(s["partitions"] * (caps[n] + seg) for n, s in topics.items())
    assert worst <= volume * kb.USABLE_FRACTION, (
        f"{profile}: {worst} bytes > 80 % of the volume (D84)"
    )


@pytest.mark.parametrize("profile", ["min12", "q16", "full24"])
def test_the_committed_caps_are_what_the_budget_computes(profile: str) -> None:
    """The profile files hold the numbers of results/M14/kafka_disk_budget.json (three banks, D101),
    which the budget computes from the record sizes it wrote down: a change of either one fails
    here. The two-bank budget of D83 stays in results/M09 and is checked as it was."""
    from ops import kafka_disk_budget as kb
    from stream import banks

    names = {
        "bank_a.raw": "bankA", "bank_b.raw": "bankB", "bank_c.raw": "bankC",
        "tx.canonical": "canonical", "tx.features": "features", "tx.scores": "scores",
        "tx.late": "late", "tx.dlq": "dlq",
    }  # fmt: skip
    registry = banks.load()
    # the budget's banks are the registry's: a bank added there needs the budget measured again
    assert tuple(b.raw_topic for b in registry.banks.values()) == kb.BANK_TOPICS_OWNERS3
    doc = json.loads(kb.OUT_OWNERS3.read_text())
    want = kb.budget(
        profile,
        doc["per_record_disk_bytes"],
        doc["fraction_of_replayed_records"],
        kb.BANK_TOPICS_OWNERS3,
        registry.canonical_partitions(),
    )
    assert doc["profiles"][profile] == json.loads(json.dumps(want))
    have = yaml.safe_load((HELM / "profiles" / profile / "kafka.yaml").read_text())["retention"]
    caps = dict(have["bytes"])
    # a bank registered later gets the largest raw figure: never unlimited
    assert caps.pop("bankDefault") == max(caps["bankA"], caps["bankB"], caps["bankC"]) > 0
    assert {names[t]: c for t, c in want["retention_bytes_per_partition"].items()} == caps


@pytest.mark.parametrize("profile", ["min12", "q16", "full24"])
def test_the_two_bank_budget_of_d83_still_computes_what_it_wrote(profile: str) -> None:
    from ops import kafka_disk_budget as kb

    doc = json.loads(kb.OUT.read_text())
    want = kb.budget(profile, doc["per_record_disk_bytes"], doc["fraction_of_replayed_records"])
    assert doc["profiles"][profile] == json.loads(json.dumps(want))
