"""M12 step 1: what SageMaker allows on this account, read-only.

    uv run python -m ops.sagemaker_preflight   # -> results/M12/preflight.json

Reads Service Quotas (training and processing job usage per instance type), the Free-plan state,
EC2 instance specs (a SageMaker ml.X is the EC2 type X) and on-demand prices from the Price List
API. Creates nothing and requests no quota increase. Needs `aws login` for the `stream-aml` profile.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PROFILE = os.environ.get("AML_AWS_PROFILE", "stream-aml")
REGION = "us-east-2"
LOCATION = "US East (Ohio)"
# the preference list, big -> medium (CPU XGBoost; GPU types only because they are the only ones
# with training quota). 48 threads is the ceiling: hist stops scaling beyond ~32-48.
TRAIN_CANDIDATES = (
    "ml.g6.12xlarge", "ml.g5.12xlarge", "ml.g6e.12xlarge", "ml.g5.8xlarge", "ml.g6.8xlarge",
    "ml.g5.4xlarge", "ml.g6.4xlarge",
)  # fmt: skip
PROCESS_CANDIDATES = ("ml.m5.12xlarge", "ml.m5.8xlarge", "ml.c5.9xlarge", "ml.m5.4xlarge",
                      "ml.t3.xlarge", "ml.t3.large")  # fmt: skip
CPU_EXAMPLES = ("ml.m5.12xlarge", "ml.m5.8xlarge", "ml.c5.9xlarge", "ml.m5.4xlarge")


def aws(*args: str, region: str = REGION) -> Any:
    out = subprocess.run(
        ["aws", "--profile", PROFILE, "--region", region, "--output", "json", *args],
        capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    return json.loads(out) if out.strip() else None


def quotas() -> dict[str, dict[str, float]]:
    """{'training': {type: value}, 'processing': {...}} for every type that has a quota."""
    found: dict[str, dict[str, float]] = {"training": {}, "processing": {}}
    for q in aws("service-quotas", "list-service-quotas", "--service-code", "sagemaker")["Quotas"]:
        m = re.match(r"(ml\.\S+) for (training|processing) job usage$", q["QuotaName"])
        if m:
            found[m.group(2)][m.group(1)] = q["Value"]
    return found


def price(instance: str, component: str) -> dict[str, Any] | None:
    flt = [
        f"Type=TERM_MATCH,Field=location,Value={LOCATION}",
        f"Type=TERM_MATCH,Field=instanceName,Value={instance}",
        f"Type=TERM_MATCH,Field=component,Value={component}",
    ]
    out = aws(
        "pricing", "get-products", "--service-code", "AmazonSageMaker", "--filters", *flt,
        region="us-east-1",
    )  # fmt: skip
    for item in out["PriceList"]:
        p = json.loads(item)
        for term in p["terms"].get("OnDemand", {}).values():
            for dim in term["priceDimensions"].values():
                return {
                    "usd_per_hour": float(dim["pricePerUnit"]["USD"]),
                    "memory": p["product"]["attributes"].get("memory"),
                    "usagetype": p["product"]["attributes"].get("usagetype"),
                }
    return None


def ec2_vcpus(instance: str) -> int | None:
    try:
        out = aws(
            "ec2", "describe-instance-types", "--instance-types", instance.removeprefix("ml.")
        )
        return int(out["InstanceTypes"][0]["VCpuInfo"]["DefaultVCpus"])
    except (subprocess.CalledProcessError, KeyError, IndexError):
        return None


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common

    q = quotas()
    plan = aws("freetier", "get-account-plan-state", region="us-east-1")
    doc: dict[str, Any] = {
        "check": "SageMaker preflight (M12 step 1): quotas, plan and on-demand prices; read-only",
        "profile": PROFILE,
        "region": REGION,
        "free_plan": {k: plan[k] for k in ("accountPlanType", "accountPlanStatus",
                                           "accountPlanRemainingCredits", "accountPlanExpirationDate")},  # noqa: E501
        "instance_totals": "Number of instances across all training jobs: 4; across all processing jobs: 4",  # noqa: E501
        "requested_cpu_types": {
            t: {"training_quota": q["training"].get(t), "processing_quota": q["processing"].get(t)}
            for t in CPU_EXAMPLES
        },
        "cpu_training_types_with_quota_above_zero": sorted(
            t for t, v in q["training"].items() if v > 0 and not t.startswith(("ml.g", "ml.p"))
        ),
        "training_types_with_quota_above_zero": sorted(t for t, v in q["training"].items() if v > 0),  # noqa: E501
        "processing_types_with_quota_above_zero": sorted(
            t for t, v in q["processing"].items() if v > 0
        ),
        "training_candidates": {},
        "processing_candidates": {},
        "note": "Quota 0 for every CPU instance type in both job kinds. Training quota exists only "
        "for GPU types (1 instance each); processing only for ml.t3.medium/large/xlarge. XGBoost "
        "hist runs on the CPU of a GPU instance. No quota increase was requested.",
    }  # fmt: skip
    for t in TRAIN_CANDIDATES:
        doc["training_candidates"][t] = {
            "quota": q["training"].get(t), "vcpus": ec2_vcpus(t), **(price(t, "Training") or {}),
        }  # fmt: skip
    for t in PROCESS_CANDIDATES:
        doc["processing_candidates"][t] = {
            "quota": q["processing"].get(t), "vcpus": ec2_vcpus(t), **(price(t, "Processing") or {}),  # noqa: E501
        }  # fmt: skip
    out = ROOT / "results" / "M12" / "preflight.json"
    common.write_json(out, {**doc, **common.provenance()})
    print(
        json.dumps(
            {
                k: doc[k]
                for k in (
                    "training_types_with_quota_above_zero",
                    "processing_types_with_quota_above_zero",
                )
            },
            indent=1,
        )
    )
    print(f"-> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
