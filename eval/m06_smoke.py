"""M06 smoke: a handful of REAL calls on VALIDATION-period cases (D61, D65). PAID: needs --spend.

    uv run python -m eval.m06_smoke --ds hi_small --spend [--max-usd 1.00]

Five validation cases (one per wanted label, seeded) go through three configs, one attempt each and
no retry, so the validator outcome of every FIRST attempt is visible (that is the cascade's
escalation rate): Haiku at effort low, Haiku at effort medium, Sonnet at effort low. Per call it
records the tokens (input, output including thinking, cache read and write), latency, cost from
`config/prices.yaml`, the raw stop reason and whether the draft passed the validator, with the
draft and the validator's errors. Everything is on the validation period: reading these drafts to
tune the prompt is what that period is for; the test period is never touched here.

Guards: refuses to run without `--spend`; stops before any call that would take the run past
`--max-usd`; the key comes only from the app's own variable (`services.agent.client`). It does not
use the worker and does not edit `config/agent.yaml` (the configs are applied in-process).
Writes results/M06/<ds>/smoke_val.json.
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from services.agent import client  # noqa: E402

# One case per label: the two hop-2 structures the cap discussion is about, a fan-out, a cycle
# and a false positive (no pattern). IBM spelling; "NONE" is the false-positive truth.
LABELS = ["SCATTER-GATHER", "GATHER-SCATTER", "FAN-OUT", "CYCLE", "NONE"]


@dataclass(frozen=True)
class SmokeConfig:
    label: str
    model_key: str  # a key of `agent.yaml: models`
    effort: str


CONFIGS = [
    SmokeConfig("haiku_low", "haiku", "low"),
    SmokeConfig("haiku_medium", "haiku", "medium"),
    SmokeConfig("sonnet_low", "sonnet", "low"),
]


class BudgetExceeded(RuntimeError):
    def __init__(self, spent: Decimal, limit: Decimal, rows: list[dict[str, Any]]) -> None:
        super().__init__(f"spent {spent} of {limit} USD: the next call would exceed the budget")
        self.rows = rows


class RecordingTransport:
    """Wraps a transport and remembers the shape of the last reply (block types, thinking size)."""

    def __init__(self, inner: client.Transport) -> None:
        self._inner = inner
        self.last: dict[str, Any] = {}

    def create(self, request: dict[str, Any]) -> Any:
        response = self._inner.create(request)
        blocks = list(response.content)
        self.last = {
            "blocks": [getattr(b, "type", "?") for b in blocks],
            "thinking_chars": sum(
                len(getattr(b, "thinking", "") or "")
                for b in blocks
                if getattr(b, "type", None) == "thinking"
            ),
            "model_returned": getattr(response, "model", None),
        }
        return response


def pick_cases(cases: Sequence[Mapping[str, Any]], wanted: Sequence[str], seed: int) -> list[int]:
    """One case id per wanted label: a clean case of that pattern, or a false positive for NONE."""
    rng = random.Random(seed)
    picked = []
    for label in wanted:
        kind = "false_positive" if label == "NONE" else "clean"
        pool = sorted(c["case_id"] for c in cases if c["kind"] == kind and c["label"] == label)
        if not pool:
            raise SystemExit(f"no {kind} case labelled {label}")
        picked.append(rng.choice(pool))
    return picked


def call_row(
    transport: client.Transport,
    ctx: client.CaseContext,
    prices: client.Prices,
    base_cfg: client.AgentConfig,
    config: SmokeConfig,
    case_id: int,
) -> dict[str, Any]:
    """One FIRST attempt (no retry) at one config, with everything the report needs."""
    rec = RecordingTransport(transport)
    cfg = base_cfg.replace(effort=config.effort)
    a = client._attempt(  # noqa: SLF001 - the single-attempt building block of the policies
        rec, ctx, prices, cfg, model=cfg.models[config.model_key], number=1, prior=None
    )
    return {
        "case_id": case_id,
        "config": config.label,
        "model": a.model,
        "effort": config.effort,
        "validator": a.status,
        "errors": a.errors,
        "stop_reason": a.stop_reason,
        "input_tokens": a.input_tokens,
        "output_tokens": a.output_tokens,
        "cache_read_tokens": a.cache_read_tokens,
        "cache_creation_tokens": a.cache_creation_tokens,
        "latency_ms": a.latency_ms,
        "cost_usd": str(a.cost_usd),
        "request_id": a.request_id,
        "draft": a.draft.model_dump(mode="json") if a.draft else None,
        "raw_text": a.raw_text if a.draft is None else None,
        **rec.last,
    }


def run_calls(
    transport: client.Transport,
    prices: client.Prices,
    base_cfg: client.AgentConfig,
    configs: Sequence[SmokeConfig],
    contexts: Mapping[int, client.CaseContext],
    case_ids: Sequence[int],
    *,
    max_usd: Decimal,
) -> list[dict[str, Any]]:
    """One attempt per (config, case), configs in order, stopping before a call over budget."""
    rows: list[dict[str, Any]] = []
    spent = Decimal(0)
    for c in configs:
        for case_id in case_ids:
            if spent >= max_usd:
                raise BudgetExceeded(spent, max_usd, rows)
            rows.append(call_row(transport, contexts[case_id], prices, base_cfg, c, case_id))
            spent += Decimal(rows[-1]["cost_usd"])
            shown = ("case_id", "config", "validator", "stop_reason", "input_tokens",
                     "output_tokens", "latency_ms", "cost_usd")  # fmt: skip
            print({k: rows[-1][k] for k in shown}, flush=True)
    return rows


def summarise(rows: Sequence[Mapping[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for label in dict.fromkeys(r["config"] for r in rows):
        sel = [r for r in rows if r["config"] == label]
        outs = sorted(r["output_tokens"] for r in sel)
        out[label] = {
            "calls": len(sel),
            "validator": {
                s: sum(r["validator"] == s for r in sel) for s in ("pass", "fail", "error")
            },
            "stop_reasons": {
                s: sum(r["stop_reason"] == s for r in sel) for s in {r["stop_reason"] for r in sel}
            },
            "output_tokens": {"min": outs[0], "median": statistics.median(outs), "max": outs[-1]},
            "input_tokens_median": statistics.median(r["input_tokens"] for r in sel),
            "cache_read_tokens_total": sum(r["cache_read_tokens"] for r in sel),
            "cache_creation_tokens_total": sum(r["cache_creation_tokens"] for r in sel),
            "latency_ms_median": statistics.median(r["latency_ms"] for r in sel),
            "cost_usd_total": str(sum((Decimal(r["cost_usd"]) for r in sel), Decimal(0))),
        }
    return out


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--spend", action="store_true", help="allow the PAID calls")
    p.add_argument("--max-usd", type=Decimal, default=Decimal("1.00"))
    p.add_argument("--seed", type=int, default=0)
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    if not args.spend:
        print(f"{len(LABELS) * len(CONFIGS)} paid calls on validation cases: re-run with --spend")
        return 2
    try:
        transport = client.transport_from_env()
    except client.MissingApiKey as exc:
        print(f"{exc}: nothing was called")
        return 3

    from batch.spark import common
    from eval import m06_common
    from eval.m06_case_truth import to_schema_name
    from services.agent import drafts, evidence, prompt
    from services.common import db

    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")
    truth = json.loads(
        (
            common.ROOT / "results" / "M06" / args.ds / m06_common.result_name("case_truth", "val")
        ).read_text()
    )
    ids = pick_cases(truth["cases"], LABELS, args.seed)
    by_id = {c["case_id"]: c for c in truth["cases"]}
    cfg = client.AgentConfig.default()
    contexts: dict[int, client.CaseContext] = {}
    pool = db.service_pool(dbname=m06_common.case_db_name(args.ds, "val"))
    try:
        with pool.connection() as conn:
            source = evidence.ArrowTxSource(
                evidence.IcebergDayLoader(evidence.open_lake_table(args.ds))
            )
            for case_id in ids:
                ev, _ = evidence.build_evidence(evidence.load_case_input(conn, case_id), source)
                alerts, total = drafts.load_alert_summaries(conn, case_id)
                contexts[case_id] = client.CaseContext(
                    system=prompt.system_text(cfg.prompt_version),
                    user=prompt.render_user(ev, alerts, total, cfg.prompt_version),
                    evidence=ev,
                )
    finally:
        pool.close()

    stopped = None
    try:
        rows = run_calls(
            transport, client.load_prices(), cfg, CONFIGS, contexts, ids, max_usd=args.max_usd
        )
    except BudgetExceeded as exc:
        rows, stopped = exc.rows, str(exc)
    for r in rows:
        t = by_id[r["case_id"]]
        r["truth"] = {
            "label": t["label"],
            "schema_label": to_schema_name(t["label"]),
            "kind": t["kind"],
        }
        ev = contexts[r["case_id"]].evidence
        r["total_edges"], r["truncated"] = ev.total_edges, ev.truncated
        r["user_chars"] = len(contexts[r["case_id"]].user)
        r["pattern_matches_truth"] = (
            bool(r["draft"]) and r["draft"]["pattern_type"] == r["truth"]["schema_label"]
        )
    doc = {
        **prov,
        "dataset": args.ds,
        "split": "val",
        "seed": args.seed,
        "case_ids": ids,
        "max_tokens": cfg.max_tokens,
        "max_usd": str(args.max_usd),
        "stopped_by_budget": stopped,
        "system_chars": len(contexts[ids[0]].system),
        "summary": summarise(rows),
        "total_cost_usd": str(sum((Decimal(r["cost_usd"]) for r in rows), Decimal(0))),
        "calls": rows,
    }
    dst = common.ROOT / "results" / "M06" / args.ds / "smoke_val.json"
    common.write_json(dst, doc)
    print(
        json.dumps({"summary": doc["summary"], "total_cost_usd": doc["total_cost_usd"]}, indent=1)
    )
    print(f"wrote {dst}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
