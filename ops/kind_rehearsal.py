"""The free rehearsal of Session A on a local kind cluster (M09 Part B). No AWS call is made.

    python -m ops.kind_rehearsal up|images|deploy|publish|replay|report|down|all [--free-memory]

`make kind-rehearsal STEP=all` runs every step. It installs the same charts as `make cloud-deploy`
(infra/helm/releases.yaml, profile `kind`: one node, native-arch images loaded into it, the
Postgres catalog with a file:// warehouse through hostPath mounts, no S3, no Prometheus) and
replays the slice the M05 pipeline test used (the first 120,000 messages of 2022-09-05, both
banks, 3,000 messages/s) through connectors, Kafka, Flink, the scorer, the alert service and
Postgres. It then compares the counts with `results/M05/hi_small/idempotency.json`
(`pipeline.after_1`), the record of the local run.

Safety: every kubectl and helm call carries the dedicated kubeconfig `var/kube/kind.config`, and
`guard_cluster` refuses to run against a server that is not on this machine, so it cannot touch a
cloud cluster. The scorer needs the provenance attestation (D68): without it the rehearsal runs
everything else and says the alert comparison was NOT done.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml

from ops import cloud_scale as cs
from ops import pipeline_report as pr
from ops.pipeline_report import compare, expected_counts, sum_offsets  # noqa: F401

ROOT = cs.ROOT
CLUSTER = "stream-aml"
KUBECONFIG = ROOT / "var" / "kube" / "kind.config"
CONTEXT = f"kind-{CLUSTER}"
# EKS runs 1.36 (D81): the node image is pinned to it, not to kind's default (1.37 in v0.33).
KIND_NODE_IMAGE = "kindest/node:v1.36.4"
PROFILE = "kind"
ATTESTATION = ROOT / "results" / "M05" / "hi_small" / "attestation.json"
REFERENCE = pr.REFERENCE
RESULT = ROOT / "results" / "M09" / "kind_rehearsal.json"
DATA_ROOT = Path(os.environ.get("AML_DATA_ROOT") or "/Volumes/Shekar_ssd/project_2")
# the local stack's containers that are not needed here and hold ~5.5 GiB of Docker's 12 GiB
LOCAL_CONTAINERS_TO_PAUSE = [
    "stream-aml-flink-taskmanager-1",
    "stream-aml-flink-jobmanager-1",
    "stream-aml-redpanda-console-1",
    "stream-aml-redpanda-1",
]
WAREHOUSE_COPY = ROOT / "var" / "kind-warehouse"
SLICE = pr.SLICE  # shared with the EKS report (ops/cloud_report.py)
# a scratch cluster: a field changed by hand (kubectl set) must not stop the next install
HELM_FLAGS = ["--force-conflicts"]
LOCAL_ONLY_HOSTS = {"127.0.0.1", "localhost", "[::1]"}


class RehearsalError(RuntimeError):
    pass


# --- pure parts (unit-tested) ---------------------------------------------------------------------


def server_is_local(kubeconfig_text: str) -> bool:
    """True when the kubeconfig has exactly one cluster, on this machine, and the kind context."""
    doc = yaml.safe_load(kubeconfig_text)
    servers = [c["cluster"]["server"] for c in doc.get("clusters", [])]
    contexts = [c["name"] for c in doc.get("contexts", [])]
    if len(servers) != 1 or contexts != [CONTEXT]:
        return False
    host = servers[0].split("://", 1)[-1].rsplit(":", 1)[0]
    return host in LOCAL_ONLY_HOSTS


def kind_config(host_dir: Path, container_dir: Path | None = None) -> dict[str, Any]:
    """One node; the Iceberg warehouse is mounted at the SAME absolute path the table metadata holds
    (`container_dir`, default = `host_dir`). Docker Desktop could not bind-mount the external SSD
    (the run hung at container start), so `host_dir` is a copy of the one table under var/."""
    container_dir = container_dir or host_dir
    return {
        "kind": "Cluster",
        "apiVersion": "kind.x-k8s.io/v1alpha4",
        "nodes": [
            {
                "role": "control-plane",
                "extraMounts": [
                    {
                        "hostPath": str(host_dir),
                        "containerPath": str(container_dir),
                        "readOnly": True,
                    }
                ],
            }
        ],
    }


def replay_sets(*, warehouse: Path, pg_password: str) -> list[str]:
    """`--set` overrides of the replayer chart for the rehearsal's slice and the local catalog."""
    return [
        *pr.session_a_sets(),
        f"icebergUri=postgresql+psycopg2://postgres:{pg_password}@host.docker.internal:5432/iceberg_catalog",
        f"warehouse=file://{warehouse}",
        "hostPaths[0].name=warehouse",
        f"hostPaths[0].path={warehouse}",
    ]


# --- thin IO ------------------------------------------------------------------------------------


def _run(cmd: Sequence[str], **kw: Any) -> subprocess.CompletedProcess:
    return subprocess.run(list(cmd), cwd=ROOT, check=True, **kw)


def guard_cluster() -> None:
    if not KUBECONFIG.is_file():
        raise RehearsalError(f"{KUBECONFIG} does not exist: run the `up` step first")
    if not server_is_local(KUBECONFIG.read_text()):
        raise RehearsalError(f"{KUBECONFIG} is not a single local kind cluster: refusing to use it")


def kubectl(*args: str, **kw: Any) -> subprocess.CompletedProcess:
    guard_cluster()
    return _run(["kubectl", "--kubeconfig", str(KUBECONFIG), "--context", CONTEXT, *args], **kw)


def _text(proc: subprocess.CompletedProcess) -> str:
    return proc.stdout if isinstance(proc.stdout, str) else proc.stdout.decode()


TAG_FILE = ROOT / "var" / "kube" / "kind_image_tag"


def _sha() -> str:
    return cs._git_head()


def _image_tag() -> str:
    """Tag of the images loaded into the node (the commit they were built from); HEAD if none."""
    return TAG_FILE.read_text().strip() if TAG_FILE.is_file() else _sha()


def step_free_memory() -> list[str]:
    stopped = []
    running = _text(
        _run(["docker", "ps", "--format", "{{.Names}}"], capture_output=True, text=True)
    ).split()
    for name in LOCAL_CONTAINERS_TO_PAUSE:
        if name in running:
            _run(["docker", "stop", name], capture_output=True)
            stopped.append(name)
    return stopped


def restore_local_stack(names: Sequence[str]) -> None:
    for name in reversed(
        list(names)
    ):  # redpanda before its console, the job manager before the task manager
        subprocess.run(["docker", "start", name], capture_output=True, check=False)


def step_up() -> None:
    if not DATA_ROOT.is_dir():
        raise RehearsalError(
            f"the SSD is not mounted at {DATA_ROOT}: the replayer's table is there"
        )
    warehouse = DATA_ROOT / "warehouse"
    KUBECONFIG.parent.mkdir(parents=True, exist_ok=True)
    copy = WAREHOUSE_COPY / f"aml_{SLICE['dataset']}"
    if not copy.is_dir():  # only the one table, copied once (about 0.8 GB for hi_small)
        copy.parent.mkdir(parents=True, exist_ok=True)
        _run(["cp", "-R", str(warehouse / copy.name), str(copy)])
    cfg = ROOT / "var" / "kube" / "kind-config.yaml"
    cfg.write_text(yaml.safe_dump(kind_config(WAREHOUSE_COPY, warehouse)))
    _run(["kind", "create", "cluster", "--name", CLUSTER, "--image", KIND_NODE_IMAGE,
          "--kubeconfig", str(KUBECONFIG), "--config", str(cfg), "--wait", "180s"])  # fmt: skip
    guard_cluster()


def step_images() -> dict[str, str]:
    """Native-arch builds of every image in images.yaml, tag = HEAD, loaded into the kind node."""
    sha = _sha()
    dirty = _text(
        _run(
            ["git", "status", "--porcelain", "--untracked-files=no"], capture_output=True, text=True
        )
    ).strip()
    if dirty:
        raise RehearsalError(
            "tracked files have uncommitted changes (the tag is the commit):\n" + dirty
        )
    sizes = {}
    TAG_FILE.write_text(sha)
    for image in cs.load_images():
        name = image["name"]
        tag = f"stream-aml/{name}:{sha}"
        t0 = time.time()
        _run(["docker", "build", "--build-arg", f"GIT_SHA={sha}", "-f", image["dockerfile"],
              "-t", tag,
              image.get("context", ".")])  # fmt: skip
        loaded = subprocess.run(["kind", "load", "docker-image", tag, "--name", CLUSTER])
        if loaded.returncode:  # the containerd image store of Docker Desktop: go through a tar
            tar = ROOT / "var" / "kube" / f"{name}.tar"
            _run(["docker", "save", "-o", str(tar), tag])
            _run(["kind", "load", "image-archive", str(tar), "--name", CLUSTER])
            tar.unlink(missing_ok=True)
        sizes[name] = _text(
            _run(
                ["docker", "image", "inspect", tag, "--format", "{{.Size}}"],
                capture_output=True,
                text=True,
            )
        ).strip()
        print(f"{name}: built and loaded in {time.time() - t0:.0f}s", flush=True)
    return sizes


def agent_sets(*, warehouse: Path, pg_password: str) -> list[str]:
    """`--set` of the apps chart for the draft worker on kind: the local Postgres catalog and the
    warehouse copy that is mounted at the same path the table metadata holds."""
    return [
        f"agent.icebergUri=postgresql+psycopg2://postgres:{pg_password}@host.docker.internal:5432/iceberg_catalog",
        f"agent.warehouse=file://{warehouse}",
        "agent.hostPaths[0].name=warehouse",
        f"agent.hostPaths[0].path={warehouse}",
    ]


def step_deploy() -> None:
    guard_cluster()
    releases = cs.load_releases(profile=PROFILE, stage="deploy")
    pw = os.environ.get("AML_PG_PASSWORD", "postgres")
    cs.install_releases(
        releases, sha=_image_tag(), registry="", kubeconfig=KUBECONFIG, profile=PROFILE,
        outputs=None, run_id=cs.new_run_id(),
        extra_set=agent_sets(warehouse=DATA_ROOT / "warehouse", pg_password=pw),
        helm_flags=HELM_FLAGS,
    )  # fmt: skip


def step_publish() -> bool:
    """Model v3 and its attestation into the kind MLflow. False when there is no attestation."""
    if not ATTESTATION.is_file():
        print(
            f"NO ATTESTATION at {ATTESTATION}: the scorer cannot load a model (D68); not publishing"
        )
        return False
    _run([sys.executable, "-m", "ops.model_publish", "--target", "kind"])
    return True


def step_replay() -> None:
    guard_cluster()
    releases = cs.load_releases(profile=PROFILE, stage="replay")
    pw = os.environ.get("AML_PG_PASSWORD", "postgres")
    cs.install_releases(
        releases, sha=_image_tag(), registry="", kubeconfig=KUBECONFIG, profile=PROFILE,
        outputs=None, run_id=cs.new_run_id(),
        extra_set=replay_sets(warehouse=DATA_ROOT / "warehouse", pg_password=pw),
        helm_flags=HELM_FLAGS,
    )  # fmt: skip
    kubectl("wait", "--for=condition=complete", "job", "-l", "app.kubernetes.io/name=replayer",
            "-n", "aml", "--timeout", "20m")  # fmt: skip


def topic_total(topic: str) -> int:
    return pr.topic_total(kubectl, topic)


def committed_counts(topic: str) -> dict[str, int]:
    return pr.committed_counts(kubectl, topic)


def pg_counts() -> dict[str, int]:
    return pr.pg_counts(kubectl)


def wait_drained(
    watch: Sequence[str], *, quiet_s: int = 60, timeout_s: int = 1200
) -> dict[str, int]:
    """Until the topics' totals have not moved for `quiet_s` seconds."""
    try:
        return pr.wait_drained(
            lambda: {t: topic_total(t) for t in watch}, quiet_s=quiet_s, timeout_s=timeout_s
        )["state"]
    except pr.NotDrained as exc:
        raise RehearsalError(str(exc)) from exc


def kube_version() -> str:
    out = _text(kubectl("version", "-o", "json", capture_output=True, text=True))
    return json.loads(out)["serverVersion"]["gitVersion"]


def node_image_sizes() -> dict[str, str]:
    """Our images as the kind node's containerd lists them (native arm64, unpacked size)."""
    out = _text(
        _run(["docker", "exec", f"{CLUSTER}-control-plane", "crictl", "images"],
             capture_output=True, text=True)
    )  # fmt: skip
    sizes = {}
    for line in out.splitlines():
        parts = line.split()
        if len(parts) >= 4 and parts[0].startswith("docker.io/stream-aml/"):
            sizes[parts[0].rsplit("/", 1)[-1]] = parts[-1]
    return sizes


def step_report(attested: bool, started: float, sizes: Mapping[str, str]) -> dict[str, Any]:
    reference_file = pr.reference_path()
    reference = json.loads(reference_file.read_text())
    expected = expected_counts(reference)
    watch = ["tx.canonical", "tx.features"] + (["tx.scores"] if attested else [])
    totals = wait_drained(watch)
    got: dict[str, int | None] = {
        "canonical": totals["tx.canonical"],
        "scores": totals.get("tx.scores"),
    }
    got.update(
        pg_counts()
        if attested
        else {k: None for k in ("alerts", "cases", "case_jobs", "audit_log")}
    )
    cmp = compare(expected, got)
    pods = _text(kubectl("get", "pods", "-A", "-o", "wide", capture_output=True, text=True))
    record = {
        "git_sha": _sha(),
        "image_tag": _image_tag(),
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        "what": "kind rehearsal of Session A: no AWS call, native-arch images, local catalog",
        "slice": SLICE,
        "reference": pr.reference_label(reference_file),
        "attested": attested,
        "alert_comparison": (
            "done"
            if attested
            else "NOT DONE: no provenance attestation (D68), the scorer cannot load a model"
        ),
        "kubernetes_server": kube_version(),
        "kind_node_image": KIND_NODE_IMAGE,
        "topic_totals": totals,
        "committed_records": {t: committed_counts(t) for t in watch},
        "features_minus_scores": (
            totals["tx.features"] - totals["tx.scores"] if attested else None
        ),
        "comparison": cmp,
        "equal_to_local_run": bool(attested and cmp["all_equal"]),
        "image_sizes_in_kind_node_arm64": node_image_sizes(),
        "seconds": round(time.time() - started),
        "pods": pods.splitlines(),
    }
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(record, indent=2) + "\n")
    print(json.dumps({k: v for k, v in record.items() if k != "pods"}, indent=2))
    return record


def step_down() -> None:
    subprocess.run(["kind", "delete", "cluster", "--name", CLUSTER], check=False)
    KUBECONFIG.unlink(missing_ok=True)


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "step", choices=["up", "images", "deploy", "publish", "replay", "report", "down", "all"]
    )
    p.add_argument(
        "--free-memory",
        action="store_true",
        help="stop the local Flink and Redpanda containers while it runs",
    )
    args = p.parse_args(argv)
    started, stopped, sizes = time.time(), [], {}
    try:
        if args.free_memory:
            stopped = step_free_memory()
        if args.step in ("up", "all"):
            step_up()
        if args.step in ("images", "all"):
            sizes = step_images()
        if args.step in ("deploy", "all"):
            step_deploy()
        attested = False
        if args.step in ("publish", "all"):
            attested = step_publish()
        if args.step in ("replay", "all"):
            step_replay()
        if args.step in ("report", "all"):
            step_report(attested or ATTESTATION.is_file(), started, sizes)
        if args.step == "down":
            step_down()
    except (RehearsalError, subprocess.CalledProcessError) as exc:
        print(f"STOPPED: {exc}", file=sys.stderr)
        return 1
    finally:
        if args.step in ("down", "all", "report") and stopped:
            restore_local_stack(stopped)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
