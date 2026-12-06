"""The EKS scale replay (M09 Part B): what the `cloud-*` make targets run.

    python -m ops.cloud_scale preflight [--profile q16]          # read-only: quota vs running vCPUs
    python -m ops.cloud_scale banner up|images|deploy|replay|down --profile q16   # then asks `yes`
    python -m ops.cloud_scale images-build              # local, free: buildx amd64, tag = HEAD
    python -m ops.cloud_scale images-push               # push those to ECR (builds nothing)
    python -m ops.cloud_scale check-images                       # ECR tags must equal HEAD (deploy)
    python -m ops.cloud_scale deploy | uninstall | wait-volumes  # helm, order of releases.yaml
    python -m ops.cloud_scale teardown-check [--stack scale|glue|bootstrap|all]  # read-only
    python -m ops.cloud_scale cost-table                         # per-profile $/hour from PRICES

Everything here that calls AWS is behind a make target the owner types in their own terminal, shows
what it will do and bill, and waits for `yes` (CLAUDE.md rule 5). The pure helpers (profiles,
quota arithmetic, the image/tag guard, the leftover classifier, the cost arithmetic) are
unit-tested with AWS mocked; nothing in this file has been run against AWS yet.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path
from typing import Any

import yaml

from ops import helm_banks

ROOT = Path(__file__).resolve().parents[1]
TF_SCALE = ROOT / "infra" / "terraform" / "envs" / "scale"
HELM_DIR = ROOT / "infra" / "helm"
IMAGES_YAML = ROOT / "infra" / "docker" / "images.yaml"
RELEASES_YAML = HELM_DIR / "releases.yaml"
REGION = "us-east-2"
PROFILE = os.environ.get("AML_AWS_PROFILE") or "stream-aml"
QUOTA_CODE = (
    "L-1216C47A"  # Running On-Demand Standard (A, C, D, H, I, M, R, T, Z) instances (vCPUs)
)
ALLOWED_TYPES = ("m7i-flex.large", "c7i-flex.large")  # D24 / CLAUDE.md rule 10
VCPU = {"m7i-flex.large": 2, "c7i-flex.large": 2}

# --- node profiles (the same table is `local.profiles` in infra/terraform/envs/scale; a test
# compares them) ----------------------------------------------------------------------------------
# group -> (count, instance type). q16 = the whole 16-vCPU quota, min12 = the manual's 6-node
# fallback (D24: Kafka keeps one copy of each message), full24 = the manual's 12 nodes.
NODE_PROFILES: dict[str, dict[str, tuple[int, str]]] = {
    "none": {},  # the EKS probe: VPC and control plane only
    "q16": {
        "system": (1, "m7i-flex.large"),
        "kafka": (3, "m7i-flex.large"),
        "flink": (2, "m7i-flex.large"),
        "apps": (2, "c7i-flex.large"),
    },
    "min12": {
        "system": (1, "m7i-flex.large"),
        "kafka": (1, "m7i-flex.large"),
        "flink": (2, "m7i-flex.large"),
        "apps": (2, "c7i-flex.large"),
    },
    "full24": {
        "system": (2, "m7i-flex.large"),
        "kafka": (3, "m7i-flex.large"),
        "flink": (4, "m7i-flex.large"),
        "apps": (3, "c7i-flex.large"),
    },
}
# min12 is Session A's profile and the default (D81); q16 is Session B only, asked for by name.
DEFAULT_PROFILE = "min12"
# What each profile means for the platform (the Helm values per profile say the same; tested).
PROFILE_PLATFORM = {
    "none": {"kafka_replicas": 0, "replication_factor": 0, "min_isr": 0, "flink_parallelism": 0},
    "q16": {"kafka_replicas": 3, "replication_factor": 3, "min_isr": 2, "flink_parallelism": 4},
    "min12": {"kafka_replicas": 1, "replication_factor": 1, "min_isr": 1, "flink_parallelism": 4},
    "full24": {"kafka_replicas": 3, "replication_factor": 3, "min_isr": 2, "flink_parallelism": 8},
}


def profile_nodes(profile: str) -> int:
    return sum(n for n, _ in NODE_PROFILES[_known(profile)].values())


def profile_vcpus(profile: str) -> int:
    return sum(n * VCPU[t] for n, t in NODE_PROFILES[_known(profile)].values())


def _known(profile: str) -> str:
    if profile not in NODE_PROFILES:
        raise ValueError(f"node profile must be one of {sorted(NODE_PROFILES)}, got {profile!r}")
    return profile


# --- preflight: the quota arithmetic -------------------------------------------------------------


def quota_vcpus(answer: Mapping[str, Any]) -> int:
    """`aws service-quotas get-service-quota` answer -> the vCPU limit."""
    return int(float(answer["Quota"]["Value"]))


def running_vcpus(describe_instances: Mapping[str, Any]) -> tuple[int, dict[str, int]]:
    """(total vCPUs of the pending/running instances, the same by `project` tag) from a
    `describe-instances` answer. The account is shared (D16): the other project's instances count
    against the same quota."""
    total, by_project = 0, {}
    for reservation in describe_instances.get("Reservations", []):
        for inst in reservation.get("Instances", []):
            if inst.get("State", {}).get("Name") not in {"pending", "running"}:
                continue
            cpu = inst.get("CpuOptions", {})
            n = int(cpu.get("CoreCount", 0)) * int(cpu.get("ThreadsPerCore", 1))
            tags = {t["Key"]: t["Value"] for t in inst.get("Tags", [])}
            owner = tags.get("project") or "untagged"
            total += n
            by_project[owner] = by_project.get(owner, 0) + n
    return total, by_project


def fit(profile: str, quota: int, running: int) -> tuple[bool, str]:
    """(fits, message). A profile that does not fit names the largest one that does."""
    need = profile_vcpus(profile)
    free = quota - running
    head = (
        f"profile {profile}: {profile_nodes(profile)} nodes = {need} vCPUs; "
        f"quota {quota}, running {running}, free {free}"
    )
    if need <= free:
        return True, f"{head}: fits"
    fits = [p for p in NODE_PROFILES if p != "none" and profile_vcpus(p) <= free]
    best = max(fits, key=profile_vcpus) if fits else None
    advice = (
        f"try the {best} profile ({profile_vcpus(best)} vCPUs): make cloud-up PROFILE={best}"
        if best
        else "no profile fits: stop the other project's instances or ask for a quota increase"
    )
    return False, f"{head}: DOES NOT FIT; {advice}"


# --- images: tags equal HEAD ----------------------------------------------------------------------


def load_images(path: Path = IMAGES_YAML) -> list[dict[str, Any]]:
    doc = yaml.safe_load(path.read_text())
    return doc["images"] if isinstance(doc, dict) else doc


def tag_problems(
    repositories: Sequence[str], tags_by_repo: Mapping[str, Sequence[str]], head: str
) -> list[str]:
    """Repos that do not have an image tagged with HEAD's full SHA (the deploy guard)."""
    out = []
    for repo in repositories:
        tags = tags_by_repo.get(repo, [])
        if head not in tags:
            have = ", ".join(t[:12] for t in tags) or "no tags"
            out.append(f"{repo}: no image tagged {head[:12]} (has: {have})")
    return out


# --- teardown-check: what is left ----------------------------------------------------------------


@dataclass(frozen=True)
class Leftover:
    kind: str
    name: str
    detail: str = ""
    stack: str = ""  # the `stack` tag: scale | glue | bootstrap; "" = not attributable


def classify(
    found: Sequence[Leftover], expected_permanent: Sequence[str] = ()
) -> tuple[bool, list[str]]:
    """(clean, lines). `expected_permanent` are names that are meant to stay (ttl=permanent: the
    state bucket); they are listed apart and do not stop the answer being CLEAN."""
    stay = [f for f in found if f.name in expected_permanent]
    bad = [f for f in found if f.name not in expected_permanent]
    lines = [f"LEFTOVER {f.kind}: {f.name} {f.detail}".rstrip() for f in bad]
    lines += [f"expected (ttl=permanent) {f.kind}: {f.name}" for f in stay]
    return not bad, lines


# --- cost: prices cited, arithmetic only ---------------------------------------------------------


# USD, us-east-2, Linux On-Demand, shared tenancy. Read on 2026-12-03 from AWS's public Price List
# files (the pricing web pages render no prices); `PRICE_SOURCES` has the file and its publish time.
PRICES: dict[str, Decimal | None] = {
    "m7i-flex.large": Decimal("0.09576"),  # per hour
    "c7i-flex.large": Decimal("0.08479"),  # per hour
    "eks_control_plane": Decimal("0.10"),  # per cluster-hour, standard support
    "ebs_gp3_gb_month": Decimal("0.08"),  # 3,000 IOPS and 125 MB/s included
    "public_ipv4_hour": Decimal("0.005"),  # per address-hour
    "ecr_gb_month": Decimal("0.10"),
}
PRICES_READ_ON = "2026-12-03"
_PL = "https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws"
PRICE_SOURCES = {
    "m7i-flex.large": f"{_PL}/AmazonEC2/current/us-east-2/index.json (2026-12-01T19:55:09Z)",
    "c7i-flex.large": f"{_PL}/AmazonEC2/current/us-east-2/index.json (2026-12-01T19:55:09Z)",
    "ebs_gp3_gb_month": f"{_PL}/AmazonEC2/current/us-east-2/index.json (2026-12-01T19:55:09Z)",
    "eks_control_plane": f"{_PL}/AmazonEKS/current/us-east-2/index.json (2026-11-11T15:35:57Z)",
    "public_ipv4_hour": f"{_PL}/AmazonVPC/current/us-east-2/index.json (2026-11-30T18:27:28Z)",
    "ecr_gb_month": f"{_PL}/AmazonECR/current/us-east-2/index.json (2026-11-27T15:28:12Z)",
}
# The manual's planned session lengths (M09 B3, B4): plan figures, not measurements.
SESSION_HOURS = {"A (bring-up and smoke test)": Decimal("2.5"), "B (scale)": Decimal("5")}
NODE_DISK_GB = 20
KAFKA_PVC_GB = 100  # B2: gp3 100 Gi per broker
HOURS_PER_MONTH = Decimal(730)  # AWS's convention for monthly-to-hourly


def cost_per_hour(
    profile: str,
    *,
    node_disk_gb: int,
    kafka_pvc_gb: int,
    pvcs: int,
    prices: Mapping[str, Decimal | None] | None = None,
) -> dict[str, Decimal]:
    """$/hour of a profile: nodes + EKS control plane + EBS (node root volumes and Kafka PVCs) +
    one public IPv4 per node. An estimate from list prices, not a measurement."""
    prices = prices or PRICES
    missing = [k for k, v in prices.items() if v is None]
    if missing:
        raise ValueError(f"prices not filled in: {missing}")
    nodes = Decimal(0)
    for count, itype in NODE_PROFILES[_known(profile)].values():
        nodes += count * prices[itype]  # type: ignore[operator]
    n_nodes = profile_nodes(profile)
    ebs_gb = n_nodes * node_disk_gb + pvcs * kafka_pvc_gb
    parts = {
        "nodes": nodes,
        "eks_control_plane": prices["eks_control_plane"],  # type: ignore[dict-item]
        "ebs": ebs_gb * prices["ebs_gp3_gb_month"] / HOURS_PER_MONTH,  # type: ignore[operator]
        "public_ipv4": n_nodes * prices["public_ipv4_hour"],  # type: ignore[operator]
    }
    parts["total"] = sum(parts.values(), Decimal(0))
    return {k: v.quantize(Decimal("0.0001"), ROUND_HALF_EVEN) for k, v in parts.items()}


# --- teardown-check: the tagging API's answer -----------------------------------------------------

# ARN service/type pairs that bill while they exist (or block removing a VPC); anything else that
# carries the project tag (IAM roles, subnets, security groups, Glue jobs) is free to leave.
BILLABLE = {
    ("ec2", "instance"),
    ("ec2", "volume"),
    ("ec2", "snapshot"),
    ("ec2", "natgateway"),
    ("ec2", "elastic-ip"),
    ("ec2", "network-interface"),
    ("eks", "cluster"),
    ("eks", "nodegroup"),
    ("elasticloadbalancing", "loadbalancer"),
    ("ecr", "repository"),
    ("s3", ""),
    ("logs", "log-group"),
}


def arn_kind(arn: str) -> tuple[str, str]:
    """`arn:aws:ec2:us-east-2:111:volume/vol-1` -> ('ec2', 'volume'); S3 buckets have no type."""
    parts = arn.split(":", 5)
    service = parts[2] if len(parts) > 2 else ""
    resource = parts[5] if len(parts) > 5 else ""
    kind = resource.split("/", 1)[0].split(":", 1)[0] if service != "s3" else ""
    return service, kind


# The Terraform roots and what `make teardown-check` does with each. The `stack` tag is a default
# tag of every root's provider. A resource made BEFORE its root applied the tag has none: the two
# kept-by-design buckets are recognised by their name prefix (and listed as kept); anything else
# without a stack counts as a leftover of the stack being judged (the safe side).
STACKS = ("scale", "glue", "bootstrap", "sagemaker")
DEFAULT_STACK = "scale"
STACK_BY_NAME_PREFIX = {
    "stream-aml-glue-": "glue",
    "stream-aml-tfstate-": "bootstrap",
    "stream-aml-sagemaker-": "sagemaker",
}

# S3 Standard, us-east-2, first 50 TB, USD per GiB-month: 0.023 (AWS Price List AmazonS3 us-east-2,
# published 2026-11-29T21:33:00Z, read 2026-12-03). CloudWatch Logs storage, USD per GB-month: 0.03
# (AmazonCloudWatch us-east-2, published 2026-11-25T15:02:40Z). Everything else a kept stack holds
# (IAM roles, Glue jobs and databases, the Athena workgroup, budgets) is not billed while idle.
S3_GB_MONTH = Decimal("0.023")
LOGS_GB_MONTH = Decimal("0.03")


def stack_of(arn_name: str, tags: Mapping[str, str]) -> str:
    stack = tags.get("stack", "")
    if stack:
        return stack
    for prefix, inferred in STACK_BY_NAME_PREFIX.items():
        if arn_name.startswith(prefix):
            return inferred
    return ""


def tagged_leftovers(answer: Mapping[str, Any]) -> list[tuple[Leftover, str]]:
    """(leftover, ttl tag) for every billable resource in a `get-resources` answer."""
    out = []
    for item in answer.get("ResourceTagMappingList", []):
        arn = item["ResourceARN"]
        if arn_kind(arn) not in BILLABLE:
            continue
        tags = {t["Key"]: t["Value"] for t in item.get("Tags", [])}
        service, kind = arn_kind(arn)
        name = arn.split(":", 5)[-1]
        out.append(
            (
                Leftover(
                    f"{service}:{kind}" if kind else service, name, stack=stack_of(name, tags)
                ),
                tags.get("ttl", "?"),
            )
        )
    return out


def verdict(
    found: Sequence[tuple[Leftover, str]], stack: str = DEFAULT_STACK
) -> tuple[bool, list[str], list[Leftover]]:
    """(clean, lines, kept). CLEAN means nothing of `stack` is left. A resource of another stack is
    returned in `kept` (it is meant to stay); one with no stack tag and no known name is judged as
    a leftover. `stack="all"` judges everything (the old behaviour). ttl=permanent ones that are
    judged are listed as expected."""
    judged = [(f, ttl) for f, ttl in found if stack == "all" or f.stack in (stack, "")]
    kept = [f for f, _ in found if stack != "all" and f.stack not in (stack, "")]
    permanent = [f.name for f, ttl in judged if ttl == "permanent"]
    clean, lines = classify([f for f, _ in judged], expected_permanent=permanent)
    return clean, lines, kept


def kept_line(item: Leftover, size_bytes: int | None, stored_bytes: int | None = None) -> str:
    """One line about a resource that stays: what it is and its approximate monthly cost."""
    head = f"kept (stack {item.stack}) {item.kind}: {item.name}"
    if item.kind == "s3":
        if size_bytes is None:
            return f"{head}: size not read, cost unknown"
        cost = (Decimal(size_bytes) / 2**30 * S3_GB_MONTH).quantize(Decimal("0.01"))
        return (
            f"{head}: {size_bytes / 2**30:,.2f} GiB, about ${cost}/month (S3 Standard $0.023/GiB)"
        )
    if item.kind == "logs:log-group" and stored_bytes is not None:
        cost = (Decimal(stored_bytes) / 10**9 * LOGS_GB_MONTH).quantize(Decimal("0.01"))
        return f"{head}: {stored_bytes / 10**9:,.3f} GB, about ${cost}/month (Logs $0.03/GB)"
    return f"{head}: not billed while idle"


def _bucket_bytes(bucket: str) -> int | None:
    """Total object bytes of a bucket (read-only listing); None if it cannot be read."""
    try:
        out = _aws(
            "s3api", "list-objects-v2", "--bucket", bucket, "--query", "[sum(Contents[].Size)]"
        )
    except subprocess.CalledProcessError:
        return None
    return int(out[0] or 0) if out else 0


# The Resource Groups Tagging API keeps listing an instance or a network interface for a while
# after it is gone (D105: 4 terminated instances and 1 ENI after a clean `terraform destroy`; the
# session before it, the same). For these two kinds the live state decides, not the tag listing.
LIVE_CHECKED = ("ec2:instance", "ec2:network-interface")
GONE = "gone"


def live_state(item: Leftover) -> str:
    """`gone` if the resource no longer exists (NotFound) or is `terminated`; else its state
    (`running`, `in-use`, ...). Any other failure (no credentials, throttling) is `unknown`, which
    is judged as still there: an answer we could not read never makes a leftover disappear."""
    ident = item.name.rsplit("/", 1)[-1]
    try:
        if item.kind == "ec2:instance":
            out = _aws("ec2", "describe-instances", "--instance-ids", ident, quiet=True)
            states = [i["State"]["Name"] for r in out["Reservations"] for i in r["Instances"]]
            state = states[0] if states else GONE
            return GONE if state == "terminated" else state
        out = _aws(
            "ec2", "describe-network-interfaces", "--network-interface-ids", ident, quiet=True
        )
        return out["NetworkInterfaces"][0]["Status"] if out["NetworkInterfaces"] else GONE
    except subprocess.CalledProcessError as exc:
        return GONE if "NotFound" in (exc.stderr or "") else "unknown"


def without_the_gone(
    found: Sequence[tuple[Leftover, str]],
    live: Callable[[Leftover], str] = live_state,
) -> tuple[list[tuple[Leftover, str]], list[str]]:
    """(what is really still there, one line per entry dropped because it is gone)."""
    still, dropped = [], []
    for entry in found:
        item = entry[0]
        state = live(item) if item.kind in LIVE_CHECKED else ""
        if state == GONE:
            dropped.append(
                f"not a leftover (listed, but gone when asked): {item.kind}: {item.name}"
            )
        else:
            still.append(entry)
    return still, dropped


def teardown_check(stack: str = DEFAULT_STACK) -> int:
    answer = _aws(
        "resourcegroupstaggingapi",
        "get-resources",
        "--tag-filters",
        "Key=project,Values=stream-aml",
    )
    found = tagged_leftovers(answer)
    # what the tagging API does not always return: CSI volumes, NAT gateways, clusters by name.
    # All of these can only belong to the scale stack.
    extra: list[Leftover] = []
    for cluster in _aws("eks", "list-clusters")["clusters"]:
        if cluster.startswith("stream-aml"):
            extra.append(Leftover("eks:cluster", cluster, stack="scale"))
    vols = _aws(
        "ec2", "describe-volumes", "--filters", "Name=tag-key,Values=ebs.csi.aws.com/cluster"
    )
    extra += [
        Leftover("ec2:volume", v["VolumeId"], v["State"], stack="scale") for v in vols["Volumes"]
    ]
    nat = _aws("ec2", "describe-nat-gateways", "--filter", "Name=state,Values=available,pending")
    extra += [
        Leftover("ec2:natgateway", n["NatGatewayId"], stack="scale") for n in nat["NatGateways"]
    ]
    # what blocks deleting the VPC or bills without the project tag (a stray LoadBalancer Service)
    vpcs = _aws("ec2", "describe-vpcs", "--filters", "Name=tag:stack,Values=scale")["Vpcs"]
    for vpc in vpcs:
        extra.append(
            Leftover("ec2:vpc", vpc["VpcId"], "(free, but destroy did not remove it)", "scale")
        )
        flt = f"Name=vpc-id,Values={vpc['VpcId']}"
        enis = _aws("ec2", "describe-network-interfaces", "--filters", flt)["NetworkInterfaces"]
        extra += [
            Leftover("ec2:network-interface", e["NetworkInterfaceId"], stack="scale") for e in enis
        ]
        sgs = _aws("ec2", "describe-security-groups", "--filters", flt)["SecurityGroups"]
        extra += [
            Leftover("ec2:security-group", g["GroupId"], stack="scale")
            for g in sgs
            if g["GroupName"] != "default"
        ]
    for lb in _aws("elbv2", "describe-load-balancers")["LoadBalancers"]:
        if lb.get("VpcId") in {v["VpcId"] for v in vpcs}:
            extra.append(Leftover("elbv2:loadbalancer", lb["LoadBalancerName"], stack="scale"))
    extra += [
        Leftover(
            "ec2:elastic-ip",
            a["AllocationId"],
            "unassociated" if "AssociationId" not in a else "",
            "scale",
        )
        for a in _aws("ec2", "describe-addresses", "--filters", "Name=tag:stack,Values=scale")[
            "Addresses"
        ]
    ]
    groups = _aws("logs", "describe-log-groups", "--log-group-name-prefix", "/aws/eks/stream-aml")
    extra += [
        Leftover("logs:log-group", g["logGroupName"], stack="scale") for g in groups["logGroups"]
    ]
    for kind, call, key in (
        ("training-job", "list-training-jobs", "TrainingJobSummaries"),
        ("processing-job", "list-processing-jobs", "ProcessingJobSummaries"),
    ):
        for status in ("InProgress", "Stopping"):
            for job in _aws("sagemaker", call, "--status-equals", status)[key]:
                # a running job bills until it ends; finished job records are free and not listed
                extra.append(
                    Leftover(
                        f"sagemaker:{kind}",
                        job[key.replace("Summaries", "Name")],
                        status,
                        "sagemaker",
                    )  # fmt: skip
                )
    seen = {f.name for f, _ in found}
    listed = found + [(e, "session") for e in extra if e.name not in seen]
    listed, gone = without_the_gone(listed)
    clean, lines, kept = verdict(listed, stack)
    if gone:
        print("\n".join(gone))
    print("\n".join(lines) if lines else f"nothing of stack={stack} is left")
    total = Decimal(0)
    for item in kept:
        size = _bucket_bytes(item.name) if item.kind == "s3" else None
        print(kept_line(item, size))
        if size is not None:
            total += Decimal(size) / 2**30 * S3_GB_MONTH
    if kept:
        print(f"kept, S3 storage only: about ${total.quantize(Decimal('0.01'))}/month in total")
    print(f"CLEAN (stack={stack})" if clean else f"NOT CLEAN (stack={stack})")
    return 0 if clean else 1


# --- AWS / helm / terraform: thin ----------------------------------------------------------------


def _aws(*args: str, quiet: bool = False) -> Any:
    """`quiet`: do not print the failure (the caller reads `exc.stderr` and decides)."""
    cmd = ["aws", "--profile", PROFILE, "--region", REGION, "--output", "json", *args]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    except subprocess.CalledProcessError as exc:
        if not quiet:
            print(f"aws {' '.join(args[:2])} failed (exit {exc.returncode}):", file=sys.stderr)
            print((exc.stderr or "").strip() or "(no stderr)", file=sys.stderr)
        raise
    return json.loads(out) if out.strip() else None


def _git_head() -> str:
    return subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout.strip()


def preflight(profile: str) -> int:
    from ops import aws_crt

    if problem := aws_crt.crt_problem():  # before any AWS call: fail at the start of a session
        print(f"preflight: {problem}", file=sys.stderr)
        return 2
    quota = quota_vcpus(
        _aws(
            "service-quotas",
            "get-service-quota",
            "--service-code",
            "ec2",
            "--quota-code",
            QUOTA_CODE,
        )
    )
    running, by_project = running_vcpus(
        _aws(
            "ec2",
            "describe-instances",
            "--filters",
            "Name=instance-state-name,Values=pending,running",
        )
    )
    ok, message = fit(profile, quota, running)
    print(message)
    if by_project:
        print("running vCPUs by project tag: " + json.dumps(by_project, sort_keys=True))
    return 0 if ok else 1


# --- images, deploy, uninstall: pure parts -------------------------------------------------------


def load_releases(
    path: Path = RELEASES_YAML, *, profile: str | None = None, stage: str | None = None
) -> list[dict[str, Any]]:
    """The ordered Helm releases (`infra/helm/releases.yaml`), for one profile and stage. Refuses a
    file that is missing or empty: `cloud-deploy` then has nothing to install and must say so, not
    do nothing quietly. `stage` None = every release (uninstall)."""
    if not path.is_file():
        raise SystemExit(f"{path} does not exist: the Helm charts have not been written yet")
    doc = yaml.safe_load(path.read_text()) or {}
    releases = doc.get("releases") if isinstance(doc, dict) else None
    if not releases:
        raise SystemExit(f"{path} lists no releases")
    for r in releases:
        missing = [k for k in ("name", "chart", "namespace") if k not in r]
        if missing:
            raise SystemExit(f"release {r.get('name', '?')}: missing {missing} in {path}")
    if profile is not None:
        releases = [r for r in releases if profile not in r.get("skip_profiles", [])]
    if stage is not None:
        releases = [r for r in releases if r.get("stage", "deploy") == stage]
    return releases


def helm_install_args(
    release: Mapping[str, Any],
    *,
    sha: str,
    registry: str,
    kubeconfig: Path,
    profile: str | None = None,
    outputs: Mapping[str, Any] | None = None,
    run_id: str | None = None,
    extra_set: Sequence[str] = (),
    bank_registry: Any = None,
) -> list[str]:
    """`helm upgrade --install` arguments for one release. Local charts are paths under
    infra/helm; images are `--set image.registry=... --set image.tag=<git sha>`; the values files
    are the chart's own, the release's `values`, then `profiles/<profile>/<name>.yaml` (if any)."""
    chart = str(release["chart"])
    if not chart.startswith(("oci://", "http")) and "/" not in chart.removeprefix("./"):
        chart = str(HELM_DIR / chart)
    elif (HELM_DIR / chart).exists():
        chart = str(HELM_DIR / chart)
    args = [
        "helm", "upgrade", "--install", release["name"], chart,
        "--namespace", release["namespace"], "--create-namespace",
        "--kubeconfig", str(kubeconfig),
    ]  # fmt: skip
    if release.get("version"):
        args += ["--version", str(release["version"])]
    for values in release.get("values", []):
        args += ["--values", str(HELM_DIR / values)]
    if profile:
        profile_file = HELM_DIR / "profiles" / profile / f"{release['name']}.yaml"
        if profile_file.is_file():
            args += ["--values", str(profile_file)]
    if release.get("image_tag"):
        args += ["--set", f"image.registry={registry}", "--set", f"image.tag={sha}"]
    for key, value in (release.get("set") or {}).items():
        args += ["--set", f"{key}={value}"]
    for key, rel in (release.get("set_files") or {}).items():
        args += ["--set-file", f"{key}={ROOT / rel}"]
    if release.get("banks"):  # the banks come from config/banks.yaml, never from a chart (M14, P18)
        args += ["--set-json", helm_banks.set_json(bank_registry)]
        if release.get("stage") == "replay":
            args += ["--set", f"replayOwners={helm_banks.replay_owners(bank_registry)}"]
            if helm_banks.replay_owners(bank_registry) > 2:
                # three banks: ONE Job for all of them. One Job per bank leaves review/api
                # unplaced on min12 and q16 (results/M14/node_budget_*.json, D102); an explicit
                # `combined=` in the extra settings still wins (it comes later)
                args += ["--set", "combined=true"]
    if outputs:  # EKS only: a kind cluster has no Terraform outputs
        for key, template in (release.get("set_outputs") or {}).items():
            args += ["--set", f"{key}={str(template).format(**{k: v for k, v in outputs.items()})}"]
    if release.get("run_id") and run_id:
        args += ["--set", f"runId={run_id}"]
    for pair in extra_set:
        args += ["--set", pair]
    if release.get("wait", True):
        args += ["--wait", "--timeout", str(release.get("timeout", "15m"))]
    return args


def helm_template_args(
    release: Mapping[str, Any],
    *,
    sha: str,
    registry: str,
    profile: str | None = None,
    outputs: Mapping[str, Any] | None = None,
    run_id: str | None = "r0101000000",
    extra_set: Sequence[str] = (),
    bank_registry: Any = None,
) -> list[str]:
    """`helm template` arguments equal to what `helm_install_args` installs (offline renders: the
    tests and the node budget). Only the flags that change the rendered objects are kept."""
    full = helm_install_args(
        release, sha=sha, registry=registry, kubeconfig=Path("/nonexistent"), profile=profile,
        outputs=outputs, run_id=run_id, extra_set=extra_set, bank_registry=bank_registry,
    )  # fmt: skip
    args = ["helm", "template", full[3], full[4], "--namespace", release["namespace"]]
    i = 5
    while i < len(full):
        if full[i] in ("--values", "--set", "--set-json", "--set-file", "--version"):
            args += [full[i], full[i + 1]]
            i += 2
        else:  # --namespace, --create-namespace, --kubeconfig, --wait, --timeout
            i += 2 if full[i] in ("--namespace", "--kubeconfig", "--timeout") else 1
    return args


def wait_for_args(spec: Mapping[str, Any], kubeconfig: Path) -> list[str]:
    """`kubectl wait` for a custom resource Helm cannot see (a Kafka, a FlinkDeployment)."""
    if spec.get("jsonpath"):
        condition = f"--for=jsonpath={spec['jsonpath']}={spec['value']}"
    else:
        condition = f"--for=condition={spec['condition']}"
    target = [spec["resource"], "--all"] if spec.get("all") else [spec["resource"]]
    return [
        "kubectl", "--kubeconfig", str(kubeconfig), "wait", condition, *target,
        "--namespace", spec["namespace"], "--timeout", str(spec.get("timeout", "10m")),
    ]  # fmt: skip


def uninstall_order(releases: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """Reverse of the install order: apps and the Kafka custom resource go before the operators
    that must still be running to delete the PVCs (Strimzi `deleteClaim`)."""
    return list(reversed(list(releases)))


OURS_NAMESPACES = {
    "kafka",
    "aml",
    "monitoring",  # no volume today (emptyDir); a Prometheus or Grafana PVC would land here
}  # the namespaces of our charts (the CSI driver tags a volume with its PVC's)


def is_ours(volume: Mapping[str, Any]) -> bool:
    """A CSI-made volume of this project: the project tag (`extraVolumeTags`, whose key was not
    verified against the add-on schema) OR a PVC in one of our namespaces, which the driver itself
    records. A volume in the account that is neither (edgarqa's) must not block our teardown."""
    tags = {t["Key"]: t["Value"] for t in volume.get("Tags", [])}
    if tags.get("project") == "stream-aml":
        return True
    return tags.get("kubernetes.io/created-for/pvc/namespace") in OURS_NAMESPACES


def volumes_left(describe_volumes: Mapping[str, Any]) -> list[str]:
    """Ids (with state) of OUR CSI-made EBS volumes, from a `describe-volumes` answer."""
    return [
        f"{v['VolumeId']} ({v['State']})" for v in describe_volumes.get("Volumes", []) if is_ours(v)
    ]


def volumes_unattributed(describe_volumes: Mapping[str, Any]) -> list[str]:
    """CSI-made volumes that are not ours: reported, never waited for."""
    return [
        f"{v['VolumeId']} ({v['State']})"
        for v in describe_volumes.get("Volumes", [])
        if not is_ours(v)
    ]


def pvcs_left(kubectl_pvcs: Mapping[str, Any]) -> list[str]:
    return [
        f"{i['metadata']['namespace']}/{i['metadata']['name']}"
        for i in kubectl_pvcs.get("items", [])
    ]


# --- images, deploy, uninstall: thin (AWS, docker, helm, kubectl) --------------------------------

KUBECONFIG = ROOT / "var" / "kube" / "scale.config"


def _sh(cmd: Sequence[str], **kw: Any) -> subprocess.CompletedProcess:
    return subprocess.run(list(cmd), cwd=ROOT, check=True, **kw)


def _tf_outputs() -> dict[str, Any]:
    out = subprocess.run(
        ["terraform", f"-chdir={TF_SCALE}", "output", "-json"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return {k: v["value"] for k, v in json.loads(out).items()}


def _registry(urls: Mapping[str, str]) -> str:
    return next(iter(urls.values())).split("/", 1)[0]  # the host holds the account id: not printed


def ecr_tags(repo: str) -> list[str]:
    """Tags in an ECR repository. A repository that does not exist has none; any other failure
    (credentials, permissions, the network) is raised, never read as "no image": a push on that
    reading could rebuild everything, or hit an immutable tag."""
    try:
        out = _aws("ecr", "describe-images", "--repository-name", repo)
    except subprocess.CalledProcessError as exc:
        if "RepositoryNotFoundException" in (exc.stderr or ""):
            return []
        raise
    return [t for i in out["imageDetails"] for t in i.get("imageTags", [])]


def images_to_build(
    images: Sequence[Mapping[str, Any]], tags_by_repo: Mapping[str, Sequence[str]], sha: str
) -> tuple[list[Mapping[str, Any]], list[str]]:
    """(to build, names to skip). ECR tags are IMMUTABLE and the tag is the git SHA, so an image
    whose tag is already there cannot be pushed again (the push is refused) and would be the same
    build."""
    build, skip = [], []
    for image in images:
        if sha in tags_by_repo.get(f"stream-aml/{image['name']}", []):
            skip.append(image["name"])
        else:
            build.append(image)
    return build, skip


def check_images() -> int:
    head = _git_head()
    repos = [f"stream-aml/{i['name']}" for i in load_images()]
    problems = tag_problems(repos, {r: ecr_tags(r) for r in repos}, head)
    if problems:
        print(
            f"NOT DEPLOYING: ECR does not hold HEAD ({head[:12]}) for every image:", file=sys.stderr
        )
        print("\n".join(f"  - {p}" for p in problems), file=sys.stderr)
        print(
            "after committing: `make cloud-images-build`, `make cloud-images`, then this again",
            file=sys.stderr,
        )
        return 1
    print(f"all {len(repos)} images are tagged {head[:12]} in ECR")
    return 0


LOCAL_IMAGE_PREFIX = "stream-aml-amd64"  # not stream-aml/: the kind rehearsal builds arm64 there
REVISION_LABEL = "org.opencontainers.image.revision"


def local_tag(name: str, sha: str) -> str:
    """Where `make cloud-images-build` leaves a linux/amd64 image until `make cloud-images`
    pushes it."""
    return f"{LOCAL_IMAGE_PREFIX}/{name}:{sha}"


def _dirty_tracked() -> str:
    return subprocess.run(
        ["git", "status", "--porcelain", "--untracked-files=no"],
        cwd=ROOT, capture_output=True, text=True, check=True,
    ).stdout.strip()  # fmt: skip


def _clean_tree_or_say() -> bool:
    dirty = _dirty_tracked()
    if dirty:
        print(
            "NOT BUILDING: tracked files have uncommitted changes (the tag is the commit):",
            file=sys.stderr,
        )
        print(dirty, file=sys.stderr)
    return not dirty


def local_image_problem(inspect_output: str | None, sha: str) -> str | None:
    """Why a local image cannot be pushed as HEAD's, from `docker image inspect --format
    '{{.Architecture}} {{index .Config.Labels "<revision label>"}}'`; None when it can."""
    if inspect_output is None:
        return "not built"
    parts = inspect_output.split()
    arch = parts[0] if parts else ""
    revision = parts[1] if len(parts) > 1 else ""
    if arch != "amd64":
        return f"architecture {arch or 'unknown'}, not amd64"
    if revision != sha:
        return f"built from {revision[:12] or 'an unknown commit'}, not {sha[:12]}"
    return None


def _inspect_local(name: str, sha: str) -> str | None:
    done = subprocess.run(
        ["docker", "image", "inspect", local_tag(name, sha), "--format",
         "{{.Architecture}} {{index .Config.Labels \"" + REVISION_LABEL + "\"}}"],
        cwd=ROOT, capture_output=True, text=True,
    )  # fmt: skip
    return done.stdout.strip() if done.returncode == 0 else None


def build_local() -> int:
    """`make cloud-images-build`: build every image of images.yaml for linux/amd64 on this machine,
    tagged with HEAD's SHA. No AWS call, no cluster needed, free. An image already built at HEAD
    is kept (same commit, same build)."""
    if not _clean_tree_or_say():
        return 1
    sha = _git_head()
    for image in load_images():
        name = image["name"]
        if local_image_problem(_inspect_local(name, sha), sha) is None:
            print(f"{name}: {sha[:12]} is already built here (linux/amd64): kept")
            continue
        cmd = [
            "docker", "buildx", "build", "--platform", "linux/amd64",
            "--build-arg", f"GIT_SHA={sha}", "-f", image["dockerfile"],
            "-t", local_tag(name, sha), "--load", image.get("context", "."),
        ]  # fmt: skip
        print(f"{name}: building {local_tag(name, sha).rsplit('/', 1)[-1][:40]}")
        _sh(cmd)
    print(f"built for linux/amd64 at {sha[:12]}: `make cloud-images` pushes them after cloud-up")
    return 0


def push_images() -> int:
    """`make cloud-images`: push the images `cloud-images-build` made at HEAD to ECR. Builds
    nothing: an image that is missing locally, or was built from another commit or another
    architecture, stops the push before anything is sent."""
    if not _clean_tree_or_say():
        return 1
    sha = _git_head()
    urls = _tf_outputs()["ecr_repositories"]
    images = load_images()
    todo, skipped = images_to_build(
        images,
        {f"stream-aml/{i['name']}": ecr_tags(f"stream-aml/{i['name']}") for i in images},
        sha,
    )
    for name in skipped:
        print(f"{name}: {sha[:12]} is already in ECR (tags are immutable): skipped")
    if not todo:
        print(f"every image is already in ECR at {sha[:12]}: nothing to push")
        return 0
    problems = []
    for image in todo:
        why = local_image_problem(_inspect_local(image["name"], sha), sha)
        if why:
            problems.append(f"{image['name']}: {why}")
    if problems:
        print(f"NOT PUSHING: HEAD is {sha[:12]} and these are not ready here:", file=sys.stderr)
        print("\n".join(f"  - {p}" for p in problems), file=sys.stderr)
        print("run `make cloud-images-build` (free, local) first, then this again", file=sys.stderr)
        return 1
    password = subprocess.run(
        ["aws", "--profile", PROFILE, "--region", REGION, "ecr", "get-login-password"],
        capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    _sh(
        ["docker", "login", "--username", "AWS", "--password-stdin", _registry(urls)],
        input=password,
        text=True,
    )
    for image in todo:
        name = image["name"]
        remote = f"{urls[name]}:{sha}"
        print(f"{name}: pushing {remote.rsplit('/', 1)[-1][:40]}")
        _sh(["docker", "tag", local_tag(name, sha), remote])
        _sh(["docker", "push", remote])
    return 0


def _kubeconfig(cluster: str) -> Path:
    KUBECONFIG.parent.mkdir(parents=True, exist_ok=True)
    cmd = [
        "aws",
        "--profile",
        PROFILE,
        "--region",
        REGION,
        "eks",
        "update-kubeconfig",
        "--name",
        cluster,
        "--kubeconfig",
        str(KUBECONFIG),
        "--alias",
        "stream-aml-scale",
    ]
    try:
        subprocess.run(cmd, capture_output=True, text=True, check=True)
    except subprocess.CalledProcessError as exc:
        print(f"aws eks update-kubeconfig failed (exit {exc.returncode}):", file=sys.stderr)
        print((exc.stderr or "").strip() or "(no stderr)", file=sys.stderr)
        raise
    return KUBECONFIG


def install_releases(
    releases: Sequence[Mapping[str, Any]],
    *,
    sha: str,
    registry: str,
    kubeconfig: Path,
    profile: str,
    outputs: Mapping[str, Any] | None,
    run_id: str,
    extra_set: Sequence[str] = (),
    run: Any = None,
    helm_flags: Sequence[str] = (),
) -> None:
    """Install the releases in order; each one's `wait_for` custom resources are waited on before
    the next. `run` is the subprocess runner (a test or the kind harness replaces it)."""
    run = run or _sh
    for r in releases:
        if r.get("repo"):
            run(["helm", "repo", "add", r["repo"]["name"], r["repo"]["url"], "--force-update"])
    for r in releases:
        print(f"helm: {r['name']}", flush=True)
        run(
            helm_install_args(
                r, sha=sha, registry=registry, kubeconfig=kubeconfig, profile=profile,
                outputs=outputs, run_id=run_id,
                extra_set=extra_set if r.get("stage") == "replay" else (),
            )
            + list(helm_flags)
        )  # fmt: skip
        for spec in r.get("wait_for", []):
            run(wait_for_args(spec, kubeconfig))


def new_run_id() -> str:
    """A short id that is new per deploy: Kafka consumer group and transactional-id prefix of the
    Flink job, and part of the replayer Jobs' names (Kubernetes names: lower case)."""
    import time

    return "r" + time.strftime("%m%d%H%M%S", time.gmtime())


def deploy() -> int:
    if check_images():
        return 1
    out = _tf_outputs()
    profile = out["node_profile"]
    if profile == "none":
        print("the cluster was applied with node_profile=none: it has no nodes, nothing to deploy")
        return 1
    releases = load_releases(profile=profile, stage="deploy")
    kubeconfig = _kubeconfig(out["cluster_name"])
    install_releases(
        releases, sha=_git_head(), registry=_registry(out["ecr_repositories"]),
        kubeconfig=kubeconfig, profile=profile, outputs=out, run_id=new_run_id(),
    )  # fmt: skip
    return 0


REPLAY_WAIT = "15000s"  # a little over the replayer Job's activeDeadlineSeconds (14400)


def parse_offsets(output: str) -> dict[int, int]:
    """`kafka-get-offsets.sh` prints `topic:partition:offset` per partition."""
    out: dict[int, int] = {}
    for line in output.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[1].isdigit() and parts[2].isdigit():
            out[int(parts[1])] = int(parts[2])
    return out


def deleted_topics(start_offsets: Mapping[str, Mapping[int, int]]) -> dict[str, dict[int, int]]:
    """Topics with a partition whose log start offset is above 0: Kafka deleted records there
    (a retention rule, time or size), so counts taken from it are of a truncated topic."""
    return {
        topic: {p: o for p, o in sorted(parts.items()) if o > 0}
        for topic, parts in start_offsets.items()
        if any(o > 0 for o in parts.values())
    }


def replay_offsets_doc(
    run_id: str,
    profile: str,
    start: Mapping[str, Mapping[int, int]],
    end: Mapping[str, Mapping[int, int]],
    *,
    job_completed: bool,
) -> dict[str, Any]:
    """The record of a replay's topic offsets. INVALID when any partition's start offset is above 0
    (records were deleted under retention.bytes) or the replayer Job did not complete."""
    deleted = deleted_topics(start)
    invalid = bool(deleted) or not job_completed
    return {
        "what": "log start and end offsets of every topic after the replay (D84)",
        "run_id": run_id,
        "node_profile": profile,
        "status": "INVALID" if invalid else "VALID",
        "replayer_job_completed": job_completed,
        "topics_with_deleted_records": {
            t: {str(p): o for p, o in d.items()} for t, d in deleted.items()
        },
        "start_offsets": {t: {str(p): o for p, o in sorted(v.items())} for t, v in start.items()},
        "end_offsets": {t: {str(p): o for p, o in sorted(v.items())} for t, v in end.items()},
        "note": "an end offset counts transaction commit markers as well as records; a start "
        "offset above 0 means Kafka deleted records (retention.bytes): counts of it are short",
    }


def read_replay_offsets(
    kubeconfig: Path, run: Any = None
) -> tuple[dict[str, dict[int, int]], dict[str, dict[int, int]]]:
    """(start, end) offsets per partition of every topic of `helm_banks.replay_topics()` (the
    registry's raw topics, then the pipeline's), read on the broker."""
    run = run or _sh

    def offsets(topic: str, time_arg: str) -> dict[int, int]:
        done = run(
            ["kubectl", "--kubeconfig", str(kubeconfig), "exec", "-n", "kafka", "aml-dual-0",
             "-c", "kafka", "--", "/opt/kafka/bin/kafka-get-offsets.sh",
             "--bootstrap-server", "localhost:9092", "--topic", topic, "--time", time_arg],
            capture_output=True, text=True,
        )  # fmt: skip
        return parse_offsets(done.stdout)

    topics = helm_banks.replay_topics()
    start = {t: offsets(t, "-2") for t in topics}  # earliest
    end = {t: offsets(t, "-1") for t in topics}  # latest
    return start, end


def record_replay_offsets(
    run_id: str, profile: str, kubeconfig: Path, *, job_completed: bool, run: Any = None
) -> int:
    """Read every topic's start and end offsets in the cluster, write
    results/M09/eks_replay_<run_id>.json and print the verdict; 1 when INVALID."""
    start, end = read_replay_offsets(kubeconfig, run)
    doc = replay_offsets_doc(run_id, profile, start, end, job_completed=job_completed)
    doc.update(_provenance())
    out = ROOT / "results" / "M09" / f"eks_replay_{run_id}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, indent=2, sort_keys=True) + "\n")
    print(f"wrote {out.relative_to(ROOT)}")
    if doc["status"] == "INVALID":
        why = []
        if doc["topics_with_deleted_records"]:
            why.append(f"records were deleted in {sorted(doc['topics_with_deleted_records'])}")
        if not job_completed:
            why.append("the replayer Job did not complete")
        print(f"INVALID RUN: {'; '.join(why)}. Do not use its counts.", file=sys.stderr)
        return 1
    print("VALID: every topic's log start offset is 0")
    return 0


def _provenance() -> dict[str, Any]:
    from batch.spark import common

    return common.provenance()


APPS_READY_TIMEOUT = "10m"


def apps_ready_args(kubeconfig: Path) -> list[str]:
    return [
        "kubectl", "--kubeconfig", str(kubeconfig), "wait", "--for=condition=available",
        "deployment", "--all", "--namespace", "aml", "--timeout", APPS_READY_TIMEOUT,
    ]  # fmt: skip


def wait_apps_ready(kubeconfig: Path, run: Any = None) -> int:
    """Before the replayer starts: every Deployment in `aml` is Available. The apps release does
    not wait (the scorer Pod cannot start until `cloud-model-publish` has made its attestation
    ConfigMap), so this is where an unpublished model is caught, before the replay is spent on a
    scorer that is not there. The kind rehearsal has no such wait; it only makes this stricter."""
    run = run or subprocess.run
    done = run(apps_ready_args(kubeconfig), cwd=ROOT, capture_output=True, text=True)
    if done.returncode != 0:
        print(
            "NOT STARTING THE REPLAY: a Deployment in aml is not Available within "
            f"{APPS_READY_TIMEOUT}. Is the model published (`make cloud-model-publish`)? "
            f"kubectl said: {(done.stderr or '').strip()}",
            file=sys.stderr,
        )
        return 1
    return 0


def replay(extra_set: Sequence[str] = ()) -> int:
    """Start the replayer Jobs: the `replay`-stage release of releases.yaml. `extra_set` are
    `key=value` overrides of the chart (pacing, slice, dataset). Waits for the Job to finish, then
    records every topic's start offsets: a run in which Kafka deleted records is INVALID."""
    out = _tf_outputs()
    profile = out["node_profile"]
    if profile == "none":
        print("the cluster was applied with node_profile=none: no nodes, nothing to replay on")
        return 1
    releases = load_releases(profile=profile, stage="replay")
    if not releases:
        print("NOT STARTING: infra/helm/releases.yaml has no replay-stage release", file=sys.stderr)
        return 1
    kubeconfig = _kubeconfig(out["cluster_name"])
    if wait_apps_ready(kubeconfig) != 0:
        return 1
    run_id = new_run_id()
    install_releases(
        releases, sha=_git_head(), registry=_registry(out["ecr_repositories"]),
        kubeconfig=kubeconfig, profile=profile, outputs=out, run_id=run_id,
        extra_set=extra_set,
    )  # fmt: skip
    waited = subprocess.run(
        ["kubectl", "--kubeconfig", str(kubeconfig), "wait", "--for=condition=complete", "job",
         "-l", "app.kubernetes.io/name=replayer", "-n", "aml", "--timeout", REPLAY_WAIT],
        cwd=ROOT, capture_output=True, text=True,
    )  # fmt: skip
    if waited.returncode != 0:
        print(
            f"the replayer Job did not complete: {(waited.stderr or '').strip()}", file=sys.stderr
        )
    return record_replay_offsets(run_id, profile, kubeconfig, job_completed=waited.returncode == 0)


def check_offsets(run_id: str) -> int:
    """Re-read the offsets of a running or finished replay (a later check can find a deletion)."""
    out = _tf_outputs()
    return record_replay_offsets(
        run_id, out["node_profile"], _kubeconfig(out["cluster_name"]), job_completed=True
    )


def wait_volumes(timeout_s: int = 900, poll_s: int = 15, *, kubectl: bool = True) -> int:
    """Fail closed: return non-zero (so the destroy that follows in make does not run) unless every
    PVC and every EBS volume of ours that the CSI driver made is gone within the timeout.
    `kubectl=False` (no usable cluster API) checks the volumes through AWS only."""
    import time

    deadline = time.time() + timeout_s
    warned: set[str] = set()
    while True:
        pvcs: list[str] = []
        if kubectl:
            pvcs = pvcs_left(
                json.loads(
                    subprocess.run(
                        [
                            "kubectl",
                            "--kubeconfig",
                            str(KUBECONFIG),
                            "get",
                            "pvc",
                            "-A",
                            "-o",
                            "json",
                        ],
                        capture_output=True,
                        text=True,
                        check=True,
                    ).stdout  # fmt: skip
                )
            )
        answer = _aws(
            "ec2", "describe-volumes", "--filters", "Name=tag-key,Values=ebs.csi.aws.com/cluster"
        )
        vols = volumes_left(answer)
        for other in volumes_unattributed(answer):
            if other not in warned:
                warned.add(other)
                print(f"not ours, not waited for (CSI-tagged, no project tag): {other}")
        if not pvcs and not vols:
            print("no PVCs and no CSI-made EBS volumes of ours left")
            return 0
        if time.time() > deadline:
            print(
                f"STOPPING, nothing destroyed: still there after {timeout_s}s: {pvcs + vols}",
                file=sys.stderr,
            )
            return 1
        print(f"waiting: PVCs {pvcs}, volumes {vols}")
        time.sleep(poll_s)


def state_profile(default: str) -> str:
    """The node profile the cluster was APPLIED with (a Terraform output), not the one typed now:
    `cloud-down` must describe, and act on, what exists. `default` when there is no state."""
    try:
        got = _tf_outputs().get("node_profile")
    except (subprocess.CalledProcessError, OSError, json.JSONDecodeError):
        return default
    return got if got in NODE_PROFILES else default


def uninstall() -> int:
    """Helm releases in reverse order, then wait for the PVCs and volumes (fail closed).

    Three cases. No state or no cluster (a failed first apply): nothing was deployed, and the
    AWS-side volume check still runs. Applied with `none`: no node ever existed, so no Helm and no
    kubectl, but the AWS volume check still runs (the profile output is not proof of what a live
    cluster once held). Otherwise Helm first; an unreachable API stops here and says so."""
    try:
        out = _tf_outputs()
    except (subprocess.CalledProcessError, OSError, json.JSONDecodeError) as exc:
        # `terraform output` on an empty state SUCCEEDS with no outputs (handled below). A failure
        # means the state cannot be read (backend not initialised, expired credentials): that is
        # "unknown", never "no cluster", or Helm would be skipped on a live cluster.
        print(
            "STOPPING, nothing destroyed: the Terraform state cannot be read "
            f"({type(exc).__name__}): run the init of `make cloud-down` or fix the credentials.",
            file=sys.stderr,
        )
        return 1
    profile = out.get("node_profile")
    if not out.get("cluster_name") or profile == "none":
        why = "no cluster in the state" if not out.get("cluster_name") else "node_profile=none"
        print(f"no Helm releases to remove ({why}); checking for volumes through AWS only")
        return wait_volumes(kubectl=False)
    _kubeconfig(out["cluster_name"])
    try:
        subprocess.run(
            ["kubectl", "--kubeconfig", str(KUBECONFIG), "get", "ns", "--request-timeout=20s"],
            check=True, capture_output=True, cwd=ROOT,
        )  # fmt: skip
    except subprocess.CalledProcessError as exc:
        print(
            "STOPPING, nothing destroyed: the cluster's API does not answer (a changed laptop "
            "address against endpoint_public_access_cidrs, or expired credentials?):\n"
            + (exc.stderr or b"").decode().strip()
            + "\nFix that and run again. A raw destroy would skip the volume wait and can orphan "
            "the Kafka volumes (rule 5): not offered here.",
            file=sys.stderr,
        )
        return 1
    for r in uninstall_order(load_releases(profile=profile)):
        print(f"helm uninstall {r['name']}")
        subprocess.run(
            ["helm", "uninstall", r["name"], "--namespace", r["namespace"],
             "--kubeconfig", str(KUBECONFIG), "--wait"],
            cwd=ROOT, check=False,
        )  # fmt: skip
    return wait_volumes()


def guard_up(requested: str) -> int:
    """`cloud-up` refuses to change the profile of a cluster that exists: node groups and the EBS
    CSI add-on would be destroyed under running pods (their volumes then outlive the cleanup).
    Take it down first (`make cloud-down`), then apply the other profile."""
    try:
        applied = _tf_outputs().get("node_profile")
    except (subprocess.CalledProcessError, OSError, json.JSONDecodeError):
        applied = None
    if applied and applied != requested:
        print(
            f"NOT APPLYING: the state holds a cluster applied with node_profile={applied}, you "
            f"asked for {requested}. Changing it in place would destroy node groups under Pods. "
            "Run `make cloud-down` first.",
            file=sys.stderr,
        )
        return 1
    return 0


def guard_down(requested: str) -> int:
    """`cloud-down` passes `-var node_profile=<requested>` to the destroy, as `cloud-up` does to the
    apply. The profile that was applied is in the state: a different one asked for here would make
    the destroy plan evaluate another profile's node groups. Refuse and say which one to pass."""
    try:
        applied = _tf_outputs().get("node_profile")
    except (subprocess.CalledProcessError, OSError, json.JSONDecodeError):
        applied = None
    if applied and applied != requested:
        print(
            f"NOT DESTROYING: the state holds node_profile={applied}, `cloud-down` was given "
            f"{requested}. Run `make cloud-down PROFILE={applied}`.",
            file=sys.stderr,
        )
        return 1
    return 0


def admin_mismatch(caller_arn: str, admin_arn: str) -> str | None:
    """Why the identity running this CLI is not the cluster's admin principal, or None when it is.

    `sts get-caller-identity` shows `arn:aws:sts::<acct>:assumed-role/<role>/<session>` (no path);
    the access entry's principal is `arn:aws:iam::<acct>:role/<path>/<role>` or `:user/<name>`.
    Compared on account and role (or user) name: the check that nobody is locked out of kubectl,
    which would orphan the Kafka volumes (the cluster's creator is not an admin implicitly)."""
    c = re.match(r"arn:aws:(?:sts|iam)::(\d{12}):(assumed-role|role|user)/([^/]+)", caller_arn)
    a = re.match(r"arn:aws:iam::(\d{12}):(role|user)/(?:.+/)?([^/]+)$", admin_arn)
    if not c or not a:
        return "the caller or the admin ARN has a form this check does not know"
    if c.group(1) != a.group(1):
        return "the caller is in another account than admin_principal_arn"
    if c.group(3) != a.group(3):
        return f"the caller is `{c.group(3)}`, admin_principal_arn names `{a.group(3)}`"
    return None


def guard_admin(requested: str) -> int:
    """Before a profile with nodes: the identity that runs Helm and kubectl must be the access
    entry's principal, or the cluster can be created but not cleaned up. `none` is the probe that
    proves the entry works, so it is not held back by this."""
    if requested == "none":
        return 0
    tfvars = (TF_SCALE / "terraform.tfvars").read_text()
    m = re.search(r'^\s*admin_principal_arn\s*=\s*"([^"]+)"', tfvars, re.M)
    if not m:
        print("NOT APPLYING: admin_principal_arn is not in terraform.tfvars", file=sys.stderr)
        return 1
    caller = _aws("sts", "get-caller-identity")["Arn"]
    why = admin_mismatch(caller, m.group(1))
    if why:
        print(
            f"NOT APPLYING: {why}. Helm and kubectl would be refused, and the Kafka volumes could "
            "not be cleaned up before the destroy. Fix terraform.tfvars or the profile.",
            file=sys.stderr,
        )
        return 1
    return 0


# --- banners -------------------------------------------------------------------------------------


def hourly_line(profile: str) -> str:
    try:
        c = cost_per_hour(
            profile,
            node_disk_gb=20,
            kafka_pvc_gb=100,
            pvcs=PROFILE_PLATFORM[profile]["kafka_replicas"],
        )
    except ValueError:
        return "cost per hour: TBD (prices not filled in)"
    return (
        f"list-price estimate while up: ${c['total']}/hour (nodes ${c['nodes']}, "
        f"EKS ${c['eks_control_plane']}, EBS ${c['ebs']}, public IPv4 ${c['public_ipv4']}); "
        "an estimate, not a measurement"
    )


def banner_lines(action: str, profile: str) -> list[str]:
    head = (
        f"node profile {profile}: {profile_nodes(profile)} nodes, {profile_vcpus(profile)} vCPUs "
        "(quota 16, shared with edgarqa)"
    )
    what = {
        "up": [
            "infra/terraform/envs/scale: VPC, EKS cluster, ECR, S3, IAM"
            + (
                " (control plane only: no nodes, no add-ons)"
                if profile == "none"
                else ", node groups"
            ),
            "the cluster BILLS FROM THE MOMENT IT EXISTS, until cloud-down + teardown-check",
            "the infrastructure tool shows its plan next and asks for `yes` again",
        ],
        "images": [
            "push the linux/amd64 images that `make cloud-images-build` made at HEAD to ECR",
            "(nothing is built here: a missing or stale local image stops the push)",
        ],
        "report": [
            "read-only: kubectl against the cluster (counts, Postgres rows, offsets); waits",
            "for the pipeline to drain first; the nodes keep billing for as long as it waits",
        ],
        "deploy": ["helm install of every release in infra/helm/releases.yaml; nodes keep billing"],
        "replay": ["start the replayer Jobs; nodes keep billing for as long as the replay runs"],
        "down": [
            "helm uninstall every release, wait for the PVCs and EBS volumes to go, then destroy",
            "the infrastructure tool shows the destroy plan and asks for `yes` again",
        ],
    }[action]
    return [head, hourly_line(profile), *what]


def banner_lines_free_of_cluster(action: str) -> list[str]:
    """Banners of the targets that call AWS but start nothing that bills by the hour."""
    return {
        "readcheck": [
            "read-only: Glue GetDatabase/GetTable and S3 GETs under the Glue bucket's warehouse/",
            "reads 1,000 rows of the raw-transactions table through the Glue catalog; no Kafka",
            "cost: a handful of requests and under 100 MB of S3 reads; not measured, under a cent",
        ],
        "llm-secret": [
            "needs the cluster up (cloud-deploy): one `kubectl apply` of the Secret",
            "anthropic-api-key in namespace aml, the key read from AML_ANTHROPIC_API_KEY",
            "in this shell and sent on stdin",
            "(never an argument, a file or a log). The draft worker then starts and CALLS THE PAID",
            "Claude API on queued cases, up to $0.50 per session (apps chart, agent.maxUsd)",
        ],
        "model-publish": [
            "needs the cluster up (cloud-up, cloud-deploy): runs a kubectl port-forward to the",
            "in-cluster MLflow, registers champion v3 with its attestation, writes under models/",
            "in the scale bucket (a few MB of S3 PUTs; the cluster keeps billing while this runs)",
        ],
    }[action]


def cost_table() -> dict[str, Any]:
    """Per-profile $/hour and the estimate for the two planned sessions (list prices x the manual's
    planned hours). Not included, because they are not measured: cross-AZ data transfer (the one
    figure read firsthand is $0.010 per GB regional), disk growth, S3, ECR."""
    rows = {}
    for profile in NODE_PROFILES:
        c = cost_per_hour(
            profile,
            node_disk_gb=NODE_DISK_GB,
            kafka_pvc_gb=KAFKA_PVC_GB,
            pvcs=PROFILE_PLATFORM[profile]["kafka_replicas"],
        )
        rows[profile] = {
            "nodes": profile_nodes(profile),
            "vcpus": profile_vcpus(profile),
            "usd_per_hour": {k: str(v) for k, v in c.items()},
            "sessions_usd": {
                name: str((c["total"] * h).quantize(Decimal("0.01"), ROUND_HALF_EVEN))
                for name, h in SESSION_HOURS.items()
            },
        }
    return {
        "kind": "estimate from list prices, not a measurement",
        "prices_read_on": PRICES_READ_ON,
        "prices_usd": {k: str(v) for k, v in PRICES.items()},
        "price_sources": PRICE_SOURCES,
        "assumptions": {
            "node_root_volume_gb": NODE_DISK_GB,
            "kafka_pvc_gb": KAFKA_PVC_GB,
            "one_public_ipv4_per_node": True,
            "hours_per_month": str(HOURS_PER_MONTH),
            "session_hours_from_the_manual": {k: str(v) for k, v in SESSION_HOURS.items()},
        },
        "not_included": [
            "cross-AZ data transfer",
            "disk growth beyond the sizes above",
            "S3 and ECR storage and requests",
            "CloudWatch",
        ],
        "profiles": rows,
    }


def confirm_action(action: str, profile: str) -> None:
    from ops import cloud_glue

    if action in ("readcheck", "model-publish", "llm-secret"):
        cloud_glue.confirm(banner_lines_free_of_cluster(action))
    else:
        cloud_glue.confirm(banner_lines(action, profile))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("preflight", "cost-table"):
        sp = sub.add_parser(name)
        sp.add_argument("--profile", default=DEFAULT_PROFILE, choices=sorted(NODE_PROFILES))
    bn = sub.add_parser("banner")
    bn.add_argument(
        "action",
        choices=[
            "up",
            "images",
            "deploy",
            "replay",
            "report",
            "down",
            "readcheck",
            "model-publish",
            "llm-secret",
        ],
    )
    bn.add_argument("--profile", default=DEFAULT_PROFILE, choices=sorted(NODE_PROFILES))
    td = sub.add_parser("teardown-check")
    td.add_argument("--stack", default=DEFAULT_STACK, choices=[*STACKS, "all"])
    for name in (
        "images-build",
        "images-push",
        "check-images",
        "deploy",
        "uninstall",
        "wait-volumes",
    ):
        sub.add_parser(name)
    gu = sub.add_parser("guard-up")
    gu.add_argument("--profile", default=DEFAULT_PROFILE, choices=sorted(NODE_PROFILES))
    gd = sub.add_parser("guard-down")
    gd.add_argument("--profile", default=DEFAULT_PROFILE, choices=sorted(NODE_PROFILES))
    ro = sub.add_parser("replay-offsets")
    ro.add_argument("run_id")
    ga = sub.add_parser("guard-admin")
    ga.add_argument("--profile", default=DEFAULT_PROFILE, choices=sorted(NODE_PROFILES))
    rp = sub.add_parser("replay")
    rp.add_argument("--set", action="append", default=[], metavar="KEY=VALUE", dest="sets")
    args = p.parse_args(argv)
    if args.cmd == "preflight":
        return preflight(args.profile)
    if args.cmd == "banner":
        profile = (
            state_profile(args.profile)
            if args.action in ("down", "deploy", "replay", "report")
            else args.profile
        )
        confirm_action(args.action, profile)
        return 0
    if args.cmd == "teardown-check":
        return teardown_check(args.stack)
    handlers = {
        "images-build": build_local,
        "images-push": push_images,
        "check-images": check_images,
        "deploy": deploy,
        "uninstall": uninstall,
        "wait-volumes": wait_volumes,
    }
    if args.cmd in handlers:
        return handlers[args.cmd]()
    if args.cmd == "guard-up":
        return guard_up(args.profile)
    if args.cmd == "guard-down":
        return guard_down(args.profile)
    if args.cmd == "replay-offsets":
        return check_offsets(args.run_id)
    if args.cmd == "guard-admin":
        return guard_admin(args.profile)
    if args.cmd == "replay":
        return replay(args.sets)
    if args.cmd == "cost-table":
        print(json.dumps(cost_table(), indent=2))
        return 0
    return 2


if __name__ == "__main__":
    sys.exit(main())
