"""What the single `system` node of the min12 profile has to hold: the Pods' resource REQUESTS
against the node's allocatable capacity (M09 Part B, free, offline).

    python -m ops.node_budget [--profile min12] [--out results/M09/node_budget_min12.json]

Three sources: our own charts (rendered with `helm template`, requests summed over Deployments and
StatefulSets scheduled to group=system); the upstream charts' requests, which are the values files
(common/ then profiles/<profile>/); and the EKS add-ons, which are NOT in this repository, so their
requests are ESTIMATES from the add-ons' default manifests as remembered (marked). The node's
allocatable is also an estimate (AL2023 kubelet reservations: 11 MiB x max pods + 255 MiB of memory,
60 m + 10 m of CPU for two cores). Requests are what the scheduler counts; actual use is not
measured here. A Pod that does not fit stays Pending.
"""

from __future__ import annotations

import argparse
import json
import subprocess
from pathlib import Path
from typing import Any

import yaml

from ops import cloud_scale as cs

SYSTEM = {"group": "system"}
# m7i-flex.large: 2 vCPU, 8 GiB. 29 pods max (ENI limit); the kubelet reserves memory 255 + 11 x 29
# MiB and 100 MiB eviction headroom; CPU 60 m for the first core + 10 m for the second. The node's
# usable memory is also a little under 8 GiB: 7.6 GiB assumed. ESTIMATES.
ALLOCATABLE = {"cpu_m": 1930, "memory_mi": int(7.6 * 1024) - (255 + 11 * 29) - 100}
# EKS add-ons on every node (DaemonSets) and two replicas each of CoreDNS and the EBS CSI
# controller. ESTIMATES from the default manifests, requests only.
ADDONS_PER_NODE = {
    "kube-proxy (DaemonSet)": (100, 0),
    "vpc-cni aws-node (DaemonSet)": (25, 0),
    "eks-pod-identity-agent (DaemonSet)": (0, 0),
    "ebs-csi-node (DaemonSet, 3 containers)": (30, 120),
    "node-exporter (DaemonSet, monitoring)": (10, 32),
}
ADDONS_ONCE = {
    "coredns x2": (200, 140),
    "ebs-csi-controller x2 (6 containers each)": (120, 480),
}


def cpu_m(value: Any) -> float:
    s = str(value)
    return float(s[:-1]) if s.endswith("m") else float(s) * 1000


def mem_mi(value: Any) -> float:
    s = str(value)
    for suffix, factor in (("Mi", 1), ("Gi", 1024), ("g", 1024), ("m", 1)):
        if s.endswith(suffix):
            return float(s[: -len(suffix)]) * factor
    return float(s) / (1024 * 1024)


def _deep_merge(a: dict, b: dict) -> dict:
    out = dict(a)
    for k, v in b.items():
        out[k] = (
            _deep_merge(out[k], v) if isinstance(out.get(k), dict) and isinstance(v, dict) else v
        )
    return out


def _values(release: str, profile: str) -> dict:
    merged: dict = {}
    for f in (
        cs.HELM_DIR / "common" / f"{release}.yaml",
        cs.HELM_DIR / "profiles" / profile / f"{release}.yaml",
    ):
        if f.is_file():
            merged = _deep_merge(merged, yaml.safe_load(f.read_text()) or {})
    return merged


def _req(res: dict | None) -> tuple[float, float]:
    r = (res or {}).get("requests", {})
    return cpu_m(r.get("cpu", 0)), mem_mi(r.get("memory", 0))


def _helm_template(release: dict, profile: str) -> list[dict]:
    full = cs.helm_install_args(
        release, sha="0" * 40, registry="", kubeconfig=Path("/x"), profile=profile,
        outputs={"bucket": "b"}, run_id="r",
    )  # fmt: skip
    args = ["helm", "template", full[3], full[4]]
    i = 5
    while i < len(full):
        if full[i] in ("--values", "--set", "--set-file"):
            args += [full[i], full[i + 1]]
            i += 2
        else:
            i += 2 if full[i] in ("--namespace", "--kubeconfig", "--timeout", "--version") else 1
    done = subprocess.run(args, capture_output=True, text=True, check=True)
    return [d for d in yaml.safe_load_all(done.stdout) if d]


def system_node(profile: str = "min12") -> dict[str, Any]:
    rows: list[dict[str, Any]] = []

    def add(name: str, cpu: float, mem: float, source: str, n: int = 1) -> None:
        rows.append({"what": name, "cpu_m": cpu * n, "memory_mi": mem * n, "source": source})

    # 1. our charts: rendered
    for r in cs.load_releases(profile=profile, stage="deploy"):
        if "/" in str(r["chart"]) or not (cs.HELM_DIR / r["chart"] / "Chart.yaml").is_file():
            continue
        for d in _helm_template(r, profile):
            if d.get("kind") not in ("Deployment", "StatefulSet"):
                continue
            spec = d["spec"]["template"]["spec"]
            if spec.get("nodeSelector") != SYSTEM:
                continue
            c = sum(_req(x.get("resources"))[0] for x in spec["containers"])
            m = sum(_req(x.get("resources"))[1] for x in spec["containers"])
            add(
                f"{r['name']}/{d['metadata']['name']}",
                c,
                m,
                "rendered chart",
                d["spec"].get("replicas", 1),
            )
    # 2. upstream charts: our values files (what we set; a container we set nothing for counts 0)
    cm = _values("cert-manager", profile)
    for part in (cm, cm.get("cainjector", {}), cm.get("webhook", {})):
        add("cert-manager pod", *_req(part.get("resources")), "values file")
    add("strimzi operator", *_req(_values("strimzi", profile).get("resources")), "values file")
    fo = _values("flink-operator", profile)
    add("flink operator", *_req(fo.get("operatorPod", {}).get("resources")), "values file")
    mon = _values("monitoring", profile)
    add("prometheus", *_req(mon["prometheus"]["prometheusSpec"].get("resources")), "values file")
    add("prometheus operator", *_req(mon["prometheusOperator"].get("resources")), "values file")
    add("grafana", *_req(mon["grafana"].get("resources")), "values file")
    add("grafana sidecars x2", *_req(mon["grafana"]["sidecar"].get("resources")), "values file", 2)
    add("kube-state-metrics", *_req(mon["kube-state-metrics"].get("resources")), "values file")
    # 3. EKS add-ons: estimates
    for k, (c, m) in ADDONS_PER_NODE.items():
        add(k, c, m, "ESTIMATE")
    for k, (c, m) in ADDONS_ONCE.items():
        add(k, c, m, "ESTIMATE")
    cpu = sum(r["cpu_m"] for r in rows)
    mem = sum(r["memory_mi"] for r in rows)
    from datetime import UTC, datetime

    return {
        "git_sha": cs._git_head(),
        "timestamp": datetime.now(UTC).isoformat(timespec="seconds"),
        "profile": profile,
        "rows": rows,
        "requests": {"cpu_m": round(cpu), "memory_mi": round(mem)},
        "allocatable_estimate": ALLOCATABLE,
        "committed_percent": {
            "cpu": round(100 * cpu / ALLOCATABLE["cpu_m"], 1),
            "memory": round(100 * mem / ALLOCATABLE["memory_mi"], 1),
        },
        "over_committed": cpu > ALLOCATABLE["cpu_m"] or mem > ALLOCATABLE["memory_mi"],
        "kind": "sum of requests against an ESTIMATED allocatable; not a measurement of use",
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--profile", default="min12", choices=["min12", "q16", "full24"])
    p.add_argument("--out", type=Path)
    args = p.parse_args(argv)
    doc = system_node(args.profile)
    for r in doc["rows"]:
        print(f"{r['cpu_m']:7.0f} m {r['memory_mi']:7.0f} Mi  {r['what']}  [{r['source']}]")
    print(f"{doc['requests']['cpu_m']:7} m {doc['requests']['memory_mi']:7} Mi  TOTAL requests")
    a = doc["allocatable_estimate"]
    print(
        f"{a['cpu_m']:7} m {a['memory_mi']:7} Mi  allocatable (estimate), "
        f"committed {doc['committed_percent']}"
    )
    print("OVER-COMMITTED" if doc["over_committed"] else "fits by requests")
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(doc, indent=2) + "\n")
    return 1 if doc["over_committed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
