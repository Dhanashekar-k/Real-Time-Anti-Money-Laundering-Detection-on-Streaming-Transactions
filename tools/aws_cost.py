"""Wrap two saved Cost Explorer responses into results/M09/aws_cost.json (M11 polish step 5).

Each Cost Explorer API request costs $0.01, so the requests are made by hand, once, and this
script only reads their saved output:

    aws ce get-cost-and-usage --profile stream-aml --region us-east-1 \
      --time-period Start=2026-11-21,End=2026-12-06 --granularity MONTHLY \
      --metrics UnblendedCost --filter '{"Tags":{"Key":"project","Values":["stream-aml"]}}' \
      --group-by Type=DIMENSION,Key=SERVICE Type=DIMENSION,Key=RECORD_TYPE > tagged.json
    (the same without --filter > all.json)
    uv run python -m tools.aws_cost record --tagged tagged.json --all all.json

Nothing is estimated: the totals are sums of the response's own amounts, by record type (Usage
is the gross cost, Credit is the Free-plan credit applied against it).
"""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from collections.abc import Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results" / "M09" / "aws_cost.json"


def totals(response: dict[str, Any]) -> dict[str, Any]:
    """Sums of a get-cost-and-usage response grouped by [SERVICE, RECORD_TYPE]."""
    by_service: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    by_type: dict[str, float] = defaultdict(float)
    for period in response["ResultsByTime"]:
        for group in period["Groups"]:
            service, record = group["Keys"]
            amount = float(group["Metrics"]["UnblendedCost"]["Amount"])
            by_service[service][record] += amount
            by_type[record] += amount
    return {
        "periods": [
            {
                "start": p["TimePeriod"]["Start"],
                "end": p["TimePeriod"]["End"],
                "estimated": p.get("Estimated"),
            }
            for p in response["ResultsByTime"]
        ],  # fmt: skip
        "usd_by_record_type": {k: round(v, 2) for k, v in sorted(by_type.items())},
        "usd_usage_by_service": {
            s: round(v.get("Usage", 0.0), 2)
            for s, v in sorted(by_service.items(), key=lambda kv: -kv[1].get("Usage", 0.0))
            if round(v.get("Usage", 0.0), 2) != 0
        },
        "groups": sum(len(p["Groups"]) for p in response["ResultsByTime"]),
    }


def record(tagged: dict[str, Any], whole: dict[str, Any]) -> dict[str, Any]:
    from batch.spark import common

    t, a = totals(tagged), totals(whole)
    return {
        "check": "AWS Cost Explorer, project start to today (M11 polish step 5)",
        "profile": "stream-aml (region us-east-1 for the Cost Explorer endpoint)",
        "requests": 2,
        "request_cost_usd": 0.02,
        "metric": "UnblendedCost, monthly, grouped by SERVICE and RECORD_TYPE",
        "tagged_project_stream_aml": {
            "filter": "Tags project=stream-aml",
            **t,
            "note": "No group came back. The project tag is probably not an active cost-allocation "
            "tag in Billing (not verified), so Cost Explorer cannot filter by it.",
        },
        "whole_account": {
            "filter": "none",
            **a,
            "note": "The account is shared with other work (the Relational Database Service line "
            "is not this project's), so this is an UPPER BOUND on the project's cost. Usage is the "
            "gross charge; Credit is the Free-plan credit applied against it, so the net charge "
            "is Usage plus Credit.",
        },
        "usage_usd_whole_account": a["usd_by_record_type"].get("Usage"),
        "credit_usd_whole_account": a["usd_by_record_type"].get("Credit"),
        "net_usd_whole_account": round(
            a["usd_by_record_type"].get("Usage", 0.0) + a["usd_by_record_type"].get("Credit", 0.0),
            2,
        ),
        **common.provenance(),
    }


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("record")
    r.add_argument("--tagged", type=Path, required=True)
    r.add_argument("--all", type=Path, required=True)
    args = p.parse_args(argv)
    doc = record(json.loads(args.tagged.read_text()), json.loads(args.all.read_text()))
    common.write_json(OUT, doc)
    print(
        f"usage ${doc['usage_usd_whole_account']}, credit ${doc['credit_usd_whole_account']}, "
        f"net ${doc['net_usd_whole_account']} -> {OUT}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
