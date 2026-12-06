"""Does the whole system fit a node profile? Resource REQUESTS against allocatable, per node group
(M14; free, offline, from the manifests only: no cluster, no AWS call).

    python -m ops.capacity [--profile min12|q16|full24|all] [--out-dir results/M14]
                           [--per-bank-jobs]

For each profile it renders every release of `infra/helm/releases.yaml` with `helm template` (our
own charts) and reads the upstream charts' requests from the values files we set, adds the EKS
add-ons, then places every Pod on a node of its group (`nodeSelector`/affinity `group=...`, taints
and tolerations) with first-fit-decreasing on CPU and memory, one node at a time. A Pod that fits no
node of its group is reported, so the check is per Pod and not only a sum: a 1.4-CPU TaskManager on
a node that has 1.3 CPU left is a failure even if the group's total would have room.

What is and is not known (written into the JSON too):

* Requests are what the scheduler counts. Actual use is NOT measured here. A container with no
  requests (the Strimzi topic operator) counts 0, and a CPU limit does not exist anywhere, so a busy
  Pod can still starve a neighbour.
* The EKS add-ons (kube-proxy, vpc-cni, the EBS CSI driver, CoreDNS, the Pod Identity agent) are NOT
  in this repository, so their requests are ESTIMATES (ops/node_budget.py, as remembered from the
  default manifests). So is each node's allocatable (AL2023 kubelet reservations; 95% of the
  instance's memory is assumed usable). Instance sizes are the repository's own record
  (infra/terraform/envs/scale/README.md: m7i-flex.large 2 vCPU 8 GiB, c7i-flex.large 2 vCPU 4 GiB).
* Requests of the services that M14 added (draft worker, drift monitor, review API and UI) and of
  the monitoring on kind are first guesses, not measurements.
* Headroom is the free share of allocatable after the requests (and the DaemonSets). The rule here
  is a CHOICE, not a measurement: at least 15% of memory (an OOM kill is the failure that hurts) and
  10% of CPU (requests are guaranteed and CPU throttles) in every group. Session A's Flink group ran
  at 81% of its memory, so a stricter memory rule would call a configuration that passed too tight.
* Placement assumes nothing moves: no autoscaler (node counts are fixed, D81), no rescheduling.
* The peak is while the replayer Jobs run (they are Pods too): one Job per bank, or one in all
  with `combined=true`. One-off Jobs (the Postgres seed, cert-manager's API check) are not counted.
* Placement is worst-fit (the node with the most free memory, like the scheduler's spreading), and
  first-fit-decreasing if that fails: "fits" means a placement exists, not that the scheduler will
  find the same one.

The profile to run is the smallest one (fewest vCPUs, then fewest nodes) whose every group fits with
the headroom and whose vCPUs are within the quota (16, D16/D81).
"""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import Any

import yaml

from ops import cloud_scale as cs
from ops import node_budget as nb
from stream import banks as registry_mod

VCPU_QUOTA = 16  # D16 / D81: the account's On-Demand Standard vCPU quota in us-east-2
HEADROOM_MIN = {"cpu": 0.10, "memory": 0.15}  # a choice (see the module doc), not a measurement
MAX_PODS = 29  # per node (ENI limit of a 2-vCPU instance), an ESTIMATE as in ops/node_budget.py
USABLE_MEMORY = 0.95  # of the instance's memory (7.6 of 8 GiB in ops/node_budget.py), an ESTIMATE
GIB = 1024
INSTANCES = {  # infra/terraform/envs/scale/README.md
    "m7i-flex.large": {"vcpu": 2, "memory_gib": 8},
    "c7i-flex.large": {"vcpu": 2, "memory_gib": 4},
}
# Taints of the node groups (infra/terraform/envs/scale/README.md): kafka and flink are tainted.
GROUP_TAINTS = {"kafka": "kafka", "flink": "flink"}
# The Postgres volume is 10 GiB gp3 (profiles/<p>/postgres.yaml); the cost table's EBS lines count
# the node root volumes and the Kafka volumes only.
POSTGRES_PVC_GB = 10


@dataclass
class Pod:
    """One Pod's requests, and where it may go."""

    name: str
    cpu_m: float
    memory_mi: float
    group: str | None  # None: unconstrained, counted on the untainted `system` group
    source: str  # rendered chart | values file | ESTIMATE | custom resource
    tolerates: tuple[str, ...] = ()
    spread_key: str | None = None  # Pods with the same key must be on different nodes
    note: str = ""


def allocatable(instance: str) -> dict[str, int]:
    """Per node: what the kubelet leaves for Pods (an ESTIMATE, formula of ops/node_budget.py)."""
    gib = INSTANCES[instance]["memory_gib"]
    memory = int(USABLE_MEMORY * gib * GIB) - (255 + 11 * MAX_PODS) - 100
    return {"cpu_m": nb.ALLOCATABLE["cpu_m"], "memory_mi": memory}


def daemonset_per_node(monitoring: bool) -> dict[str, tuple[float, float]]:
    out = {k: v for k, v in nb.ADDONS_PER_NODE.items() if "node-exporter" not in k}
    if monitoring:  # kube-prometheus-stack's node-exporter runs on every node, tainted ones too
        out["node-exporter (DaemonSet, monitoring)"] = nb.ADDONS_PER_NODE[
            "node-exporter (DaemonSet, monitoring)"
        ]
    return out


# --- reading the manifests ----------------------------------------------------


def _reqs(containers: list[dict], init: list[dict] | None = None) -> tuple[float, float]:
    """What the scheduler reserves for a Pod: the larger of the containers' sum and the largest
    init container, per resource."""
    cpu = sum(nb._req(c.get("resources"))[0] for c in containers)
    mem = sum(nb._req(c.get("resources"))[1] for c in containers)
    for c in init or []:
        c_cpu, c_mem = nb._req(c.get("resources"))
        cpu, mem = max(cpu, c_cpu), max(mem, c_mem)
    return cpu, mem


def _group_of(spec: dict) -> str | None:
    sel = (spec.get("nodeSelector") or {}).get("group")
    if sel:
        return str(sel)
    terms = (
        (spec.get("affinity") or {})
        .get("nodeAffinity", {})
        .get("requiredDuringSchedulingIgnoredDuringExecution", {})
        .get("nodeSelectorTerms", [])
    )
    for term in terms:
        for expr in term.get("matchExpressions", []):
            if expr.get("key") == "group" and expr.get("values"):
                return str(expr["values"][0])
    return None


def _tolerated(spec: dict) -> tuple[str, ...]:
    return tuple(
        str(t["value"])
        for t in spec.get("tolerations", [])
        if t.get("key") == "dedicated" and t.get("value")
    )


def pods_from_docs(release: str, docs: list[dict], *, jobs: bool = False) -> list[Pod]:
    """Pods of the rendered documents: workloads, Jobs, and the custom resources whose operators
    make the Pods (a FlinkDeployment, Strimzi's Kafka and KafkaNodePool). A Job counts only with
    `jobs=True` (the replay stage): the others run once and finish."""
    pods: list[Pod] = []
    nodepool_group: str | None = None
    nodepool_tol: tuple[str, ...] = ()
    for d in docs:
        kind, name = d.get("kind"), d["metadata"]["name"]
        if kind in ("Deployment", "StatefulSet", "Job"):
            if kind == "Job" and not jobs:
                continue
            spec = d["spec"]["template"]["spec"]
            cpu, mem = _reqs(spec["containers"], spec.get("initContainers"))
            n = 1 if kind == "Job" else int(d["spec"].get("replicas", 1))
            pods += [
                Pod(
                    f"{release}/{name}",
                    cpu,
                    mem,
                    _group_of(spec),
                    "rendered chart",
                    _tolerated(spec),
                )  # fmt: skip
                for _ in range(n)
            ]
        elif kind == "FlinkDeployment":
            fd = d["spec"]
            tpl = fd["podTemplate"]["spec"]
            group, tol = _group_of(tpl), _tolerated(tpl)
            jm = fd["jobManager"]["resource"]
            tm = fd["taskManager"]["resource"]
            slots = int(fd["flinkConfiguration"]["taskmanager.numberOfTaskSlots"])
            n_tm = math.ceil(int(fd["job"]["parallelism"]) / slots)
            pods.append(
                Pod(
                    f"{release}/jobmanager",
                    nb.cpu_m(jm["cpu"]),
                    nb.mem_mi(jm["memory"]),
                    group,
                    "custom resource",
                    tol,
                )  # fmt: skip
            )
            pods += [
                Pod(
                    f"{release}/taskmanager-{i + 1}",
                    nb.cpu_m(tm["cpu"]),
                    nb.mem_mi(tm["memory"]),
                    group,
                    "custom resource",
                    tol,
                )  # fmt: skip
                for i in range(n_tm)
            ]
        elif kind == "KafkaNodePool":
            tpl = (d["spec"].get("template") or {}).get("pod") or {}
            nodepool_group, nodepool_tol = _group_of(tpl), _tolerated(tpl)
            cpu, mem = nb._req(d["spec"].get("resources"))
            spread = bool(tpl.get("affinity", {}).get("podAntiAffinity"))
            pods += [
                Pod(
                    f"{release}/broker-{i}",
                    cpu,
                    mem,
                    nodepool_group,
                    "custom resource",
                    nodepool_tol,
                    "kafka-broker" if spread else None,
                )  # fmt: skip
                for i in range(int(d["spec"]["replicas"]))
            ]
        elif kind == "Kafka":
            spec = d["spec"]
            exp = spec.get("kafkaExporter")
            if exp:
                cpu, mem = nb._req(exp.get("resources"))
                tpl = (exp.get("template") or {}).get("pod") or {}
                pods.append(
                    Pod(
                        f"{release}/kafka-exporter",
                        cpu,
                        mem,
                        _group_of(tpl),
                        "custom resource",
                        _tolerated(tpl),
                    )  # fmt: skip
                )
            if spec.get("entityOperator"):
                eo = spec["entityOperator"]
                tpl = (eo.get("template") or {}).get("pod") or {}
                cpu = mem = 0.0
                for part in ("topicOperator", "userOperator"):
                    c_cpu, c_mem = nb._req((eo.get(part) or {}).get("resources"))
                    cpu, mem = cpu + c_cpu, mem + c_mem
                pods.append(
                    Pod(
                        f"{release}/entity-operator",
                        cpu,
                        mem,
                        _group_of(tpl),
                        "custom resource",
                        _tolerated(tpl),
                        note="" if mem else "no requests set (best effort): counted 0",
                    )  # fmt: skip
                )
    return pods


def upstream_pods(profile: str) -> list[Pod]:
    """The upstream charts' Pods, from the values files we set (a container we set nothing for
    counts 0). Where they run is the nodeSelector those files set."""
    pods: list[Pod] = []

    def add(name: str, part: dict, resources: dict | None, n: int = 1) -> None:
        cpu, mem = nb._req(resources)
        group = (part.get("nodeSelector") or {}).get("group")
        pods.extend(Pod(name, cpu, mem, group, "values file") for _ in range(n))

    cm = nb._values("cert-manager", profile)
    add("cert-manager", cm, cm.get("resources"))
    add(
        "cert-manager-cainjector",
        cm.get("cainjector", {}),
        cm.get("cainjector", {}).get("resources"),
    )
    add("cert-manager-webhook", cm.get("webhook", {}), cm.get("webhook", {}).get("resources"))
    sz = nb._values("strimzi", profile)
    add("strimzi operator", sz, sz.get("resources"))
    fo = nb._values("flink-operator", profile).get("operatorPod", {})
    # the operator Pod has two containers; the chart gives the webhook one NO resources by default
    # and we set a request (D103), so the Pod's request is the sum of the two
    webhook = fo.get("webhook", {}).get("resources")
    cpu_a, mem_a = nb._req(fo.get("resources"))
    cpu_b, mem_b = nb._req(webhook)
    pods.append(Pod("flink operator", cpu_a + cpu_b, mem_a + mem_b,
                    (fo.get("nodeSelector") or {}).get("group"), "values file"))  # fmt: skip
    mon = nb._values("monitoring", profile)
    spec = mon["prometheus"]["prometheusSpec"]
    add("prometheus", spec, spec.get("resources"))
    add(
        "prometheus operator", mon["prometheusOperator"], mon["prometheusOperator"].get("resources")
    )
    graf = mon["grafana"]
    add("grafana", graf, graf.get("resources"))
    add("grafana sidecar dashboards", graf, graf["sidecar"].get("resources"))
    add("grafana sidecar datasources", graf, graf["sidecar"].get("resources"))
    ksm = mon["kube-state-metrics"]
    add("kube-state-metrics", ksm, ksm.get("resources"))
    return pods


def addon_pods() -> list[Pod]:
    """CoreDNS (2) and the EBS CSI controller (2): not in the repository, ESTIMATES, unconstrained
    (counted on the system group, as ops/node_budget.py did)."""
    cdns_c, cdns_m = nb.ADDONS_ONCE["coredns x2"]
    csi_c, csi_m = nb.ADDONS_ONCE["ebs-csi-controller x2 (6 containers each)"]
    return [Pod(f"coredns-{i}", cdns_c / 2, cdns_m / 2, None, "ESTIMATE") for i in (1, 2)] + [
        Pod(f"ebs-csi-controller-{i}", csi_c / 2, csi_m / 2, None, "ESTIMATE") for i in (1, 2)
    ]


def render_release(
    release: dict, profile: str, bank_registry: Any = None, *, combined: bool | None = None
) -> list[dict]:
    args = cs.helm_template_args(
        release, sha="0" * 40, registry="", profile=profile, outputs={"bucket": "b"},
        run_id="r", bank_registry=bank_registry,
    )  # fmt: skip
    if release["name"] == "replayer" and combined is not None:  # None: what the install does
        args += ["--set", f"combined={str(combined).lower()}"]
    if release["name"] == "replayer" and profile == "kind":
        args += ["--set", "icebergUri=x", "--set", "warehouse=file:///w"]
    done = subprocess.run(args, capture_output=True, text=True, check=True)
    return [d for d in yaml.safe_load_all(done.stdout) if d]


def _combined(pods: list[Pod]) -> bool:
    return any(p.name.endswith("-all") for p in pods)


def all_pods(profile: str, bank_registry: Any = None, *, combined: bool | None = None) -> list[Pod]:
    pods: list[Pod] = []
    for r in cs.load_releases(profile=profile):
        chart = str(r["chart"])
        if "/" in chart or not (cs.HELM_DIR / chart / "Chart.yaml").is_file():
            continue  # upstream charts: values files below
        docs = render_release(r, profile, bank_registry, combined=combined)
        pods += pods_from_docs(r["name"], docs, jobs=r.get("stage") == "replay")
    return pods + upstream_pods(profile) + addon_pods()


# --- placement ----------------------------------------------------------------


@dataclass
class Node:
    group: str
    index: int
    free_cpu: float
    free_mem: float
    pods: list[Pod] = field(default_factory=list)
    keys: set[str] = field(default_factory=set)


def place(
    pods: list[Pod], groups: dict[str, tuple[int, str]], *, monitoring: bool
) -> tuple[dict[str, list[Node]], list[Pod]]:
    """Place every Pod: worst-fit-decreasing (the node with the most free memory, like the
    scheduler's spreading), and first-fit-decreasing if that leaves a Pod out. Returns (nodes by
    group, Pods that fit nowhere). A Pod with no group goes to `system`; a Pod may only go to a
    group whose taint it tolerates."""
    best: tuple[dict[str, list[Node]], list[Pod]] | None = None
    for strategy in ("worst", "first"):
        nodes, unplaced = _place(pods, groups, monitoring=monitoring, strategy=strategy)
        if best is None or len(unplaced) < len(best[1]):
            best = (nodes, unplaced)
        if not unplaced:
            break
    assert best is not None
    return best


def _place(
    pods: list[Pod], groups: dict[str, tuple[int, str]], *, monitoring: bool, strategy: str
) -> tuple[dict[str, list[Node]], list[Pod]]:
    ds_cpu = sum(c for c, _ in daemonset_per_node(monitoring).values())
    ds_mem = sum(m for _, m in daemonset_per_node(monitoring).values())
    nodes: dict[str, list[Node]] = {}
    for group, (count, instance) in groups.items():
        a = allocatable(instance)
        nodes[group] = [
            Node(group, i, a["cpu_m"] - ds_cpu, a["memory_mi"] - ds_mem) for i in range(count)
        ]
    unplaced: list[Pod] = []
    for pod in sorted(pods, key=lambda p: (-p.memory_mi, -p.cpu_m, p.name)):
        group = pod.group or "system"
        taint = GROUP_TAINTS.get(group)
        if group not in nodes or (taint and taint not in pod.tolerates):
            unplaced.append(pod)
            continue
        candidates = [
            n
            for n in nodes[group]
            if not (pod.spread_key and pod.spread_key in n.keys)
            and pod.cpu_m <= n.free_cpu
            and pod.memory_mi <= n.free_mem
        ]
        if not candidates:
            unplaced.append(pod)
            continue
        if strategy == "worst":
            node = max(candidates, key=lambda n: (n.free_mem, n.free_cpu))
        else:
            node = candidates[0]
        node.free_cpu -= pod.cpu_m
        node.free_mem -= pod.memory_mi
        node.pods.append(pod)
        if pod.spread_key:
            node.keys.add(pod.spread_key)
    return nodes, unplaced


def group_report(group: str, nodes: list[Node], instance: str, monitoring: bool) -> dict[str, Any]:
    a = allocatable(instance)
    ds = daemonset_per_node(monitoring)
    ds_cpu, ds_mem = sum(c for c, _ in ds.values()), sum(m for _, m in ds.values())
    total_cpu, total_mem = a["cpu_m"] * len(nodes), a["memory_mi"] * len(nodes)
    pod_cpu = sum(p.cpu_m for n in nodes for p in n.pods)
    pod_mem = sum(p.memory_mi for n in nodes for p in n.pods)
    used_cpu, used_mem = pod_cpu + ds_cpu * len(nodes), pod_mem + ds_mem * len(nodes)
    free_cpu, free_mem = 1 - used_cpu / total_cpu, 1 - used_mem / total_mem
    return {
        "nodes": len(nodes),
        "instance": instance,
        "allocatable_per_node_estimate": a,
        "daemonsets_per_node": {"cpu_m": ds_cpu, "memory_mi": ds_mem},
        "pod_requests": {"cpu_m": round(pod_cpu), "memory_mi": round(pod_mem)},
        "requests_with_daemonsets": {"cpu_m": round(used_cpu), "memory_mi": round(used_mem)},
        "allocatable_total": {"cpu_m": total_cpu, "memory_mi": total_mem},
        "committed_percent": {
            "cpu": round(100 * used_cpu / total_cpu, 1),
            "memory": round(100 * used_mem / total_mem, 1),
        },
        "headroom_percent": {"cpu": round(100 * free_cpu, 1), "memory": round(100 * free_mem, 1)},
        "tightest_node_headroom_percent": {
            "cpu": round(100 * min(n.free_cpu for n in nodes) / a["cpu_m"], 1),
            "memory": round(100 * min(n.free_mem for n in nodes) / a["memory_mi"], 1),
        },
        "pods_per_node_max": max(len(n.pods) for n in nodes) + len(ds),
        "pod_count_ok": max(len(n.pods) for n in nodes) + len(ds) <= MAX_PODS,
        "headroom_ok": free_cpu >= HEADROOM_MIN["cpu"] and free_mem >= HEADROOM_MIN["memory"],
        "per_node": [
            {
                "node": f"{group}-{n.index}",
                "free_cpu_m": round(n.free_cpu),
                "free_memory_mi": round(n.free_mem),
                "pods": [
                    {"pod": p.name, "cpu_m": p.cpu_m, "memory_mi": p.memory_mi, "source": p.source}
                    for p in sorted(n.pods, key=lambda p: p.name)
                ],
            }
            for n in nodes
        ],
    }


def cost(profile: str) -> dict[str, Any]:
    """$/hour from the list prices in `ops/cloud_scale.py` (read 2026-12-03). An estimate."""
    base = cs.cost_per_hour(
        profile,
        node_disk_gb=cs.NODE_DISK_GB,
        kafka_pvc_gb=cs.KAFKA_PVC_GB,
        pvcs=cs.PROFILE_PLATFORM[profile]["kafka_replicas"],
    )
    pg = (POSTGRES_PVC_GB * cs.PRICES["ebs_gp3_gb_month"] / cs.HOURS_PER_MONTH).quantize(
        Decimal("0.0001"), ROUND_HALF_EVEN
    )
    return {
        "kind": "ESTIMATE from list prices (not a measurement)",
        "prices_read_on": cs.PRICES_READ_ON,
        "price_sources": cs.PRICE_SOURCES,
        "usd_per_hour": {
            **{k: str(v) for k, v in base.items()},
            "postgres_pvc_10gb": str(pg),
            "total_with_postgres_pvc": str(base["total"] + pg),
        },
        "not_included": [
            "cross-AZ data transfer ($0.010 per GB regional is the one figure read firsthand)",
            "S3 requests and storage (checkpoints, models), ECR storage, CloudWatch",
            "the Claude API: capped at $0.50 per session by the draft worker (apps chart)",
            "disk growth beyond the volumes' sizes",
        ],
    }


def capacity(
    profile: str, bank_registry: Any = None, *, combined: bool | None = None
) -> dict[str, Any]:
    groups = cs.NODE_PROFILES[profile]
    monitoring = any(r["name"] == "monitoring" for r in cs.load_releases(profile=profile))
    pods = all_pods(profile, bank_registry, combined=combined)
    nodes, unplaced = place(pods, groups, monitoring=monitoring)
    reports = {g: group_report(g, nodes[g], groups[g][1], monitoring) for g in groups}
    vcpus = cs.profile_vcpus(profile)
    fits = not unplaced
    headroom = all(r["headroom_ok"] and r["pod_count_ok"] for r in reports.values())
    registry = bank_registry or registry_mod.load()
    return {
        "git_sha": cs._git_head(),
        "timestamp": datetime.now(UTC).isoformat(timespec="seconds"),
        "profile": profile,
        "banks": list(registry.banks),
        "stage": "peak: the deploy releases plus the replayer Jobs, all running at once "
        + ("(one combined Job)" if _combined(pods) else "(one Job per bank)"),
        "node_groups": {g: {"count": c, "instance": t} for g, (c, t) in groups.items()},
        "vcpus": vcpus,
        "vcpu_quota": VCPU_QUOTA,
        "within_quota": vcpus <= VCPU_QUOTA,
        "headroom_rule_percent": {k: int(v * 100) for k, v in HEADROOM_MIN.items()},
        "groups": reports,
        "unplaced_pods": [
            {"pod": p.name, "cpu_m": p.cpu_m, "memory_mi": p.memory_mi, "wanted_group": p.group}
            for p in unplaced
        ],
        "every_pod_placed": fits,
        "every_group_has_headroom": headroom,
        "verdict": (
            "FITS with headroom"
            if fits and headroom and vcpus <= VCPU_QUOTA
            else "FITS BUT TIGHT (a group is under the headroom)"
            if fits and vcpus <= VCPU_QUOTA
            else "DOES NOT FIT"
            if not fits
            else "OVER THE vCPU QUOTA"
        ),
        "cost": cost(profile),
        "caveats": [
            "headroom is judged per GROUP; the tightest single node is in each group's "
            "tightest_node_headroom_percent (flink-0 holds the 1.4-CPU TaskManager)",
            "containers with no requests count 0: Prometheus's config-reloader (21.7 MiB; "
            "rendered by the operator with --config-reloader-cpu-request=0, checked against the "
            "kube-prometheus-stack 94.4.1 chart). Counted since D103 at the peaks seen on kind: "
            "the Flink operator's webhook container (448Mi; peak 442.6 MiB on one cluster, 206.7 "
            "on another), the Strimzi topic-operator (208Mi; 188.8 to 200.3 MiB) and "
            "cert-manager's three Pods (56Mi, 56Mi, 40Mi; 54.7, 52.2, 36.6 MiB, the highest of two "
            "cluster instances: the first one's 27.6, 49.5, 15.5 MiB missed a start-up spike) and "
            "the draft worker (480Mi; 457.9 MiB while drafting). A peak is Prometheus's, scraped "
            "every 30 s",
            "one-off Jobs (the Postgres seed) are not counted; init containers are (the larger "
            "of init and container sum, as the scheduler does)",
            "requests, not use: nothing here is measured on a running cluster",
            "EKS add-on requests and each node's allocatable are ESTIMATES",
            "requests of the M14 services and of kind's monitoring are first guesses",
            "no CPU limits exist, so a busy Pod can starve a neighbour",
        ],
        "pods_total": len(pods),
    }


def _brief(doc: dict[str, Any]) -> dict[str, Any]:
    return {
        "banks": doc["banks"],
        "verdict": doc["verdict"],
        "every_pod_placed": doc["every_pod_placed"],
        "every_group_has_headroom": doc["every_group_has_headroom"],
        "headroom_percent": {g: r["headroom_percent"] for g, r in doc["groups"].items()},
        "unplaced_pods": doc["unplaced_pods"],
    }


def choose(docs: dict[str, dict[str, Any]]) -> str | None:
    """The smallest profile (fewest vCPUs, then nodes) that fits with headroom inside the quota."""
    ok = [
        p
        for p, d in docs.items()
        if d["every_pod_placed"] and d["every_group_has_headroom"] and d["within_quota"]
    ]
    return min(ok, key=lambda p: (cs.profile_vcpus(p), cs.profile_nodes(p)), default=None)


def summary_lines(doc: dict[str, Any]) -> list[str]:
    lines = [
        f"{doc['profile']}: {doc['vcpus']} vCPUs (quota {doc['vcpu_quota']}), banks "
        f"{','.join(doc['banks'])}: {doc['verdict']}"
    ]
    for g, r in doc["groups"].items():
        c, h = r["committed_percent"], r["headroom_percent"]
        lines.append(
            f"  {g:7} {r['nodes']} x {r['instance']:15} committed cpu {c['cpu']:5}% mem "
            f"{c['memory']:5}%  headroom cpu {h['cpu']:5}% mem {h['memory']:5}%"
        )
    for u in doc["unplaced_pods"]:
        lines.append(
            f"  UNPLACED {u['pod']} ({u['cpu_m']} m, {u['memory_mi']} Mi, {u['wanted_group']})"
        )
    return lines


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--profile", default="all", choices=["min12", "q16", "full24", "all"])
    p.add_argument("--out-dir", type=Path)
    p.add_argument(
        "--per-bank-jobs", action="store_true",
        help="also size one replayer Job per bank (what a 3-bank install does NOT do by default)",
    )  # fmt: skip
    args = p.parse_args(argv)
    profiles = ["min12", "q16", "full24"] if args.profile == "all" else [args.profile]
    docs = {}
    for profile in profiles:
        doc = capacity(profile)
        if args.per_bank_jobs:
            doc["with_one_replayer_job_per_bank"] = _brief(capacity(profile, combined=False))
        docs[profile] = doc
        print("\n".join(summary_lines(doc)))
        if args.out_dir:
            args.out_dir.mkdir(parents=True, exist_ok=True)
            (args.out_dir / f"node_budget_{profile}.json").write_text(
                json.dumps(doc, indent=2) + "\n"
            )
    print(f"smallest that fits with headroom inside the quota: {choose(docs)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
