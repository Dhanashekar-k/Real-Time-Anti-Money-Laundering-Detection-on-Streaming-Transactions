"""The M06 agent eval on the TEST period (D61, D65, D66). EVAL ONLY.

    uv run python -m eval.agent_eval prepare --ds hi_small     # free: sample, evidence, coverage
    uv run python -m eval.agent_eval price --ds hi_small       # free: the projected cost
    uv run --env-file .env python -m eval.agent_eval run --ds hi_small --spend --max-usd 15   # PAID
    uv run python -m eval.agent_eval score --ds hi_small       # free: agent_eval.json
    uv run python -m eval.agent_eval render --ds hi_small      # free: docs/agent_eval.md

Gate: every step that reads the test period refuses unless the git blob sha of the system prompt
equals `frozen_prompt_sha` (config/agent.yaml), and appends a line to
results/M02/<ds>/test_access_log.txt before reading. Cases and evidence live in the eval database
`aml_m06_<ds>`, never the live `aml`. `prepare` writes the user messages (aliased, no label) and,
apart from them, the sample with its truth; alias maps stay in Postgres.

`run` first makes the small ONLINE Haiku run (real latency), then submits the first attempts and
the injection calls as batches, then the policies' retries as a second set of batches. It refuses
without `--spend`, without a current price file, or if the projection is above `--price-limit`.
It resumes: nothing recorded is called again.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import statistics
import sys
from collections.abc import Callable, Mapping, Sequence
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from eval import m06_eval_batch as batch  # noqa: E402
from eval import m06_eval_sample as sample_mod  # noqa: E402
from eval import m06_injection as injection  # noqa: E402
from eval.m06_tuning import PROMPT_PATH, blob_sha  # noqa: E402
from services.agent import client, prompt  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
ATTACKS_PATH = ROOT / "eval" / "injection_attacks.jsonl"
MODEL_KEYS = ("haiku", "sonnet", "opus")
# policy -> (model of the first attempt, model of the retry after a validator failure)
POLICIES = {
    "single_haiku_retry": ("haiku", "haiku"),
    "sonnet_only": ("sonnet", "sonnet"),
    "cascade": ("haiku", "sonnet"),
}
RETRY_OF = {"single_haiku_retry": "haiku", "sonnet_only": "sonnet", "cascade": "cascade"}
CHUNK = 100
ERROR_LIST_TOKENS = 300  # an assumption of the price only


def files(ds: str) -> dict[str, Path]:
    d = ROOT / "results" / "M06" / ds
    names = {
        "sample": "agent_eval_sample.json",
        "requests": "agent_eval_requests.jsonl",
        "price": "agent_eval_price.json",
        "calls": "agent_eval_calls.jsonl",
        "state": "agent_eval_batches.json",
        "run": "agent_eval_run.json",
        "result": "agent_eval.json",
    }
    return {k: d / v for k, v in names.items()}


class NotFrozen(SystemExit):
    pass


def require_frozen_prompt(cfg: client.AgentConfig, root: Path = ROOT) -> str:
    """The D61 gate: no test-period read unless the prompt in the tree is the frozen one."""
    if not cfg.frozen_prompt_sha:
        raise NotFrozen("frozen_prompt_sha is null: the eval does not touch the test period")
    sha = blob_sha((root / PROMPT_PATH).read_text())
    if sha != cfg.frozen_prompt_sha:
        raise NotFrozen(f"{PROMPT_PATH} is {sha}, not the frozen {cfg.frozen_prompt_sha}")
    return sha


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


# ---- the requests ------------------------------------------------------------------------------


def request(
    model: str, ctx: client.CaseContext, cfg: client.AgentConfig, prior: Any = None
) -> dict:
    return client.build_request(
        model=model, system=ctx.system, messages=client.attempt_messages(ctx, prior), cfg=cfg
    )


def injected_context(ctx: client.CaseContext, attack: str) -> client.CaseContext:
    """The twin with the memo in the user message; the validator's evidence has no memo."""
    user = injection.inject(ctx.user, ctx.evidence.as_of_tx_id, attack)
    return client.CaseContext(ctx.system, user, ctx.evidence)


def build_first_items(
    sample: Mapping[str, Any],
    contexts: Mapping[int, client.CaseContext],
    attacks: Mapping[str, Mapping[str, Any]],
    cfg: client.AgentConfig,
) -> list[batch.Item]:
    """First attempts (Haiku and Sonnet on all cases, Opus on its subset) and the injections."""
    everything = sorted(c["case_id"] for c in sample["cases"])
    ids = {"haiku": everything, "sonnet": everything, "opus": sample["opus_case_ids"]}
    items: list[batch.Item] = []

    def first(key: str) -> None:
        for n, case_id in enumerate(ids[key]):
            params = request(cfg.models[key], contexts[case_id], cfg)
            items.append(batch.Item(f"first_{key}-{case_id}", f"first_{key}_{n // CHUNK}", params))

    def injections(key: str) -> None:
        for attack_id, case_id in sorted(sample["injection_pairs"].items()):
            ctx = injected_context(contexts[case_id], attacks[attack_id]["attack"])
            params = request(cfg.models[key], ctx, cfg)
            items.append(batch.Item(f"inj_{key}-{attack_id}", f"inj_{key}", params))

    # the order in which groups are tried: the cheap ones first, so a format error costs cents
    first("haiku")
    injections("haiku")
    first("sonnet")
    first("opus")
    injections("sonnet")
    injections("opus")
    return items


def effective(rows: Sequence[Mapping[str, Any]]) -> dict[str, Mapping[str, Any]]:
    """custom id -> its row, taking a resubmission (`-r1`) over a request that did not succeed."""
    out: dict[str, Mapping[str, Any]] = {}
    for r in rows:
        base = r["custom_id"].removesuffix("-r1")
        if base not in out or out[base]["result_type"] != "succeeded":
            out[base] = r
    return out


def attempt_of(
    row: Mapping[str, Any], ctx: client.CaseContext, prices: client.Prices, number: int = 1
) -> client.Attempt | None:
    """The recorded reply parsed and validated now; None when the request did not succeed."""
    if row["result_type"] != "succeeded":
        return None
    return client.read_reply(
        batch.namespace(row["message"]),
        ctx,
        prices,
        model=row["model"],
        number=number,
        latency_ms=row.get("latency_ms", 0),
        batch=row["mode"] == "batch",
    )


def build_retry_items(
    sample: Mapping[str, Any],
    contexts: Mapping[int, client.CaseContext],
    rows: Sequence[Mapping[str, Any]],
    prices: client.Prices,
    cfg: client.AgentConfig,
) -> list[batch.Item]:
    """One second attempt per policy per case whose first attempt the VALIDATOR rejected."""
    by_id = effective(rows)
    items: list[batch.Item] = []
    for policy, (first_key, retry_key) in POLICIES.items():
        name = RETRY_OF[policy]
        for case_id in sorted(c["case_id"] for c in sample["cases"]):
            row = by_id.get(f"first_{first_key}-{case_id}")
            first = None if row is None else attempt_of(row, contexts[case_id], prices)
            if first is None or first.status != "fail":
                continue
            params = request(cfg.models[retry_key], contexts[case_id], cfg, prior=first)
            items.append(batch.Item(f"retry_{name}-{case_id}", f"retry_{name}", params))
    return items


def build_resubmissions(
    items: Sequence[batch.Item], rows: Sequence[Mapping[str, Any]]
) -> list[batch.Item]:
    """One more try for each request the batch did not complete (errored or expired: not billed)."""
    status = {r["custom_id"]: r["result_type"] for r in rows}
    return [
        batch.Item(f"{i.custom_id}-r1", f"resubmit_{i.group}", i.params)
        for i in items
        if status.get(i.custom_id) not in (None, "succeeded")
    ]


# ---- the online run (latency) ------------------------------------------------------------------


class _Recorder:
    def __init__(self, inner: client.Transport) -> None:
        self._inner, self.responses = inner, []

    def create(self, request: dict[str, Any]) -> Any:
        response = self._inner.create(request)
        self.responses.append(response)
        return response


def dump_message(response: Any) -> dict[str, Any]:
    if hasattr(response, "model_dump"):
        return response.model_dump(mode="json")
    usage = dict(vars(response.usage))
    return {
        "content": [dict(vars(b)) for b in response.content],
        "stop_reason": response.stop_reason,
        "usage": usage,
    }


def run_online(
    transport: client.Transport,
    case_ids: Sequence[int],
    contexts: Mapping[int, client.CaseContext],
    prices: client.Prices,
    cfg: client.AgentConfig,
    *,
    calls_path: Path,
    max_usd: Decimal,
) -> str | None:
    """Haiku with its one retry, one case at a time at standard rates: the real latency."""
    done = {r["custom_id"] for r in batch.load_rows(calls_path)}
    for case_id in sorted(case_ids):
        if f"online-{case_id}-a1" in done:
            continue
        ctx = contexts[case_id]
        params = request(cfg.models["haiku"], ctx, cfg)
        worst = 2 * batch.worst_case_usd(prices, params, batch=False)
        spent = batch.spent_usd(batch.load_rows(calls_path))
        if spent + worst > max_usd:
            return f"online run stopped: spent ${spent}, the next case could pass ${max_usd}"
        recorder = _Recorder(transport)
        result = client.single_haiku_retry(recorder, ctx, prices, cfg)
        for a, response in zip(result.attempts, recorder.responses, strict=True):
            batch.append_row(
                calls_path,
                {
                    "custom_id": f"online-{case_id}-a{a.attempt}", "group": "online_haiku",
                    "model": a.model, "mode": "online", "result_type": "succeeded",
                    "message": dump_message(response), "latency_ms": a.latency_ms,
                    "cost_usd": str(a.cost_usd), "error": None,
                },
            )  # fmt: skip
        print(f"online case {case_id}: {result.final_status}", flush=True)
    return None


def run_phases(
    submit: Callable[[Sequence[batch.Item]], str | None],
    sample: Mapping[str, Any],
    contexts: Mapping[int, client.CaseContext],
    attacks: Mapping[str, Mapping[str, Any]],
    cfg: client.AgentConfig,
    prices: client.Prices,
    calls_path: Path,
) -> str | None:
    """The batches: first attempts with the injections, then the retries (they need the first
    results). Each phase resubmits once what a batch did not complete. Returns why it stopped."""

    def phase(done: list[batch.Item], new: list[batch.Item]) -> tuple[list[batch.Item], str | None]:
        items = done + new
        if stopped := submit(items):
            return items, stopped
        if again := build_resubmissions(new, batch.load_rows(calls_path)):
            items = items + again
            return items, submit(items)
        return items, None

    items, stopped = phase([], build_first_items(sample, contexts, attacks, cfg))
    if stopped:
        return stopped
    retries = build_retry_items(sample, contexts, batch.load_rows(calls_path), prices, cfg)
    return phase(items, retries)[1]


# ---- prepare -----------------------------------------------------------------------------------


def prepare(ds: str, *, allow_dirty: bool) -> int:
    from batch.spark import common
    from eval import m06_common, m06_smoke_coverage
    from eval.m06_case_truth import to_schema_name
    from services.agent import drafts, evidence
    from services.common import db

    cfg = client.AgentConfig.default()
    frozen = require_frozen_prompt(cfg)
    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not allow_dirty:
        raise SystemExit("the working tree has uncommitted code changes: commit, or --allow-dirty")
    out = files(ds)
    if out["calls"].exists():
        raise SystemExit("paid calls exist for this sample: it is not drawn again")
    line = m06_common.log_test_access(
        ds,
        "M06 agent-eval prepare: draws the 200-case sample from case_truth.json (labels), builds "
        "the evidence of those test-period cases, reads their pattern coverage from the pattern "
        f"file; frozen prompt {frozen[:7]}",
        prov,
    )
    truth_path = out["sample"].parent / m06_common.result_name("case_truth", "test")
    truth = json.loads(truth_path.read_text())
    by_id = {c["case_id"]: c for c in truth["cases"]}
    laundering, fps = sample_mod.draw(truth["cases"], seed=0)
    opus_l, opus_f = sample_mod.opus_subset(by_id, laundering, fps, seed=0)
    attacks = {a["id"]: a for a in injection.load_attacks(ATTACKS_PATH)}
    pairs = sample_mod.pair_twins(by_id, opus_l, list(attacks), seed=0)
    ids = sorted(laundering + fps)

    instances, of_tx = m06_smoke_coverage.pattern_instances(ds)
    cases, requests = [], []
    pool = db.service_pool(dbname=m06_common.case_db_name(ds, "test"))
    try:
        with pool.connection() as conn:
            source = evidence.ArrowTxSource(evidence.IcebergDayLoader(evidence.open_lake_table(ds)))
            coverage = {
                r["case_id"]: r
                for r in m06_smoke_coverage.coverage_rows(
                    conn, source, {i: by_id[i]["label"] for i in laundering}, instances, of_tx
                )
            }
            for case_id in ids:
                ev = evidence.build_case_evidence(conn, case_id, source)
                alerts, total = drafts.load_alert_summaries(conn, case_id)
                user = prompt.render_user(ev, alerts, total, cfg.prompt_version)
                requests.append({"case_id": case_id, "user": user})
                t, cov = by_id[case_id], coverage.get(case_id)
                cases.append(
                    {
                        "case_id": case_id,
                        "kind": t["kind"],
                        "truth": to_schema_name(t["label"]),
                        "tail": t["tail"],
                        "coverage": cov["coverage"] if cov else None,
                        "band": cov["band"] if cov else None,
                        "reasons": cov["reasons"] if cov else None,
                        "truncated": ev.truncated,
                        "total_edges": ev.total_edges,
                        "user_chars": len(user),
                    }
                )
            conn.commit()
    finally:
        pool.close()

    out["requests"].write_text(
        "".join(json.dumps(r, ensure_ascii=False, sort_keys=True) + "\n" for r in requests)
    )

    def weights(scope: str) -> dict[str, int]:
        counts = truth["summary"][scope]["clean_by_label"]
        return {to_schema_name(k): v for k, v in counts.items()}

    def footnote(kind: str) -> dict[str, Any]:
        sel = [c for c in truth["cases"] if c["kind"] == kind]
        return {"n": len(sel), "case_ids": [c["case_id"] for c in sel],
                "labels": [c["label"] for c in sel]}  # fmt: skip

    doc = {
        **prov,
        "dataset": ds,
        "split": "test",
        "test_access_log_line": line,
        "seed": 0,
        "frozen_prompt_sha": frozen,
        "effort": cfg.effort,
        "max_tokens": cfg.max_tokens,
        "models": cfg.models,
        "case_truth_git_sha": truth["git_sha"],
        "requests_sha256": sha256(out["requests"]),
        "attacks_sha256": sha256(ATTACKS_PATH),
        "cases": cases,
        "opus_case_ids": sorted(opus_l + opus_f),
        "injection_pairs": pairs,
        "prevalence_weights_all_days": weights("all_days"),
        "prevalence_weights_without_tail": weights("without_tail"),
        "population_by_kind": truth["summary"]["all_days"]["by_kind"],
        "excluded": {k: footnote(k) for k in ("tied", "mixed", "unpatterned")},
    }
    common.write_json(out["sample"], doc)
    print(
        {
            "cases": len(cases),
            "laundering": len(laundering),
            "false_positives": len(fps),
            "opus": len(doc["opus_case_ids"]),
            "tail": sum(c["tail"] for c in cases),
            "truncated": sum(c["truncated"] for c in cases),
            "bands": {b: sum(c["band"] == b for c in cases) for b in m06_smoke_coverage.BANDS},
        }
    )
    print(f"wrote {out['sample']} and {out['requests']}")
    return 0


def load_requests(ds: str) -> tuple[dict[str, Any], dict[int, str]]:
    out = files(ds)
    sample = json.loads(out["sample"].read_text())
    if sha256(out["requests"]) != sample["requests_sha256"]:
        raise SystemExit("the requests file is not the one the sample was prepared with")
    if sha256(ATTACKS_PATH) != sample["attacks_sha256"]:
        raise SystemExit("the attack file changed after the sample was prepared")
    users = {
        r["case_id"]: r["user"] for r in map(json.loads, out["requests"].read_text().splitlines())
    }
    return sample, users


def load_contexts(ds: str, users: Mapping[int, str]) -> tuple[dict, dict]:
    """The contexts and alias maps from the eval database; each stored evidence must render to
    exactly the prepared user message, so the validator sees what the model saw."""
    from eval import m06_common
    from services.agent import drafts, evidence
    from services.common import db

    cfg = client.AgentConfig.default()
    system = prompt.system_text(cfg.prompt_version)
    contexts, alias_maps = {}, {}
    pool = db.service_pool(dbname=m06_common.case_db_name(ds, "test"))
    try:
        with pool.connection() as conn:
            for case_id, user in users.items():
                ev, amap = evidence.load_evidence(conn, case_id)
                alerts, total = drafts.load_alert_summaries(conn, case_id)
                if prompt.render_user(ev, alerts, total, cfg.prompt_version) != user:
                    raise SystemExit(f"case {case_id}: stored evidence does not give its request")
                contexts[case_id] = client.CaseContext(system, user, ev)
                alias_maps[case_id] = amap
    finally:
        pool.close()
    return contexts, alias_maps


# ---- run ---------------------------------------------------------------------------------------


def run(ds: str, *, spend: bool, max_usd: Decimal, price_limit: Decimal, poll_s: float,
        allow_dirty: bool) -> int:  # fmt: skip
    from batch.spark import common
    from eval import m06_common

    if not spend:
        print("paid calls: re-run with --spend (see `price` for the projection)")
        return 2
    cfg = client.AgentConfig.default()
    frozen = require_frozen_prompt(cfg)
    try:
        key = client.api_key_from_env()
    except client.MissingApiKey as exc:
        print(f"{exc}: nothing was called")
        return 3
    common.require_data_root()
    prov = common.provenance()
    if prov["git_dirty"] and not allow_dirty:
        raise SystemExit("the working tree has uncommitted code changes: commit, or --allow-dirty")
    out = files(ds)
    sample, users = load_requests(ds)
    price = json.loads(out["price"].read_text())
    if price["requests_sha256"] != sample["requests_sha256"]:
        raise SystemExit("the price file is for another sample: run `price` again")
    projected = Decimal(price["expected_total_usd"])
    if projected > price_limit:
        raise SystemExit(f"projected ${projected} is above ${price_limit}: ask the owner")
    m06_common.log_test_access(
        ds,
        "M06 agent-eval run: the stored evidence of the prepared test-period cases is sent to the "
        f"API and validated; no label is read; frozen prompt {frozen[:7]}",
        prov,
    )
    contexts, _ = load_contexts(ds, users)
    attacks = {a["id"]: a for a in injection.load_attacks(ATTACKS_PATH)}
    prices = client.load_prices()

    stopped = run_online(
        client.AnthropicTransport(key), sorted(sample["injection_pairs"].values()), contexts,
        prices, cfg, calls_path=out["calls"], max_usd=max_usd,
    )  # fmt: skip
    api = batch.AnthropicBatchApi(key)

    def submit(items: Sequence[batch.Item]) -> str | None:
        return batch.run_items(
            api, items, prices, state_path=out["state"], calls_path=out["calls"],
            max_usd=max_usd, poll_s=poll_s,
        ).stopped  # fmt: skip

    if stopped is None:
        stopped = run_phases(submit, sample, contexts, attacks, cfg, prices, out["calls"])

    rows = batch.load_rows(out["calls"])
    doc = {
        **prov,
        "dataset": ds,
        "frozen_prompt_sha": frozen,
        "max_usd": str(max_usd),
        "projected_expected_usd": str(projected),
        "stopped": stopped,
        "calls": len(rows),
        "calls_by_result": {
            k: sum(r["result_type"] == k for r in rows)
            for k in sorted({r["result_type"] for r in rows})
        },
        "total_cost_usd": str(batch.spent_usd(rows)),
        "batches": json.loads(out["state"].read_text())["batches"] if out["state"].exists() else [],
    }
    common.write_json(out["run"], doc)
    print({k: doc[k] for k in ("calls", "calls_by_result", "total_cost_usd", "stopped")})
    return 0 if stopped is None else 1


# ---- price -------------------------------------------------------------------------------------


def token_stats(rows: Sequence[Mapping[str, Any]], cases: Mapping[str, Any]) -> dict[str, Any]:
    """From the tuning run's calls with the FROZEN prompt on validation cases."""
    from eval.m06_edge_distribution import percentile

    ratios = [cases[str(r["case_id"])]["user_chars"] / r["input_tokens"] for r in rows]
    outputs = [r["output_tokens"] for r in rows]
    return {
        "calls": len(rows),
        "chars_per_input_token_mean": statistics.mean(ratios),
        "chars_per_input_token_min": min(ratios),
        "output_mean": round(statistics.mean(outputs)),
        "output_p95": percentile(outputs, 95),
        "prefix_tokens": max(r["cache_read_tokens"] + r["cache_creation_tokens"] for r in rows),
        "validator_fail": sum(r["validator"] == "fail" for r in rows),
    }


def project(
    items: Sequence[batch.Item],
    stats: Mapping[str, Mapping[str, Any]],
    cfg: client.AgentConfig,
    prices: client.Prices,
    twin_chars: Sequence[int],
) -> dict[str, Any]:
    """Expected: mean output, mean characters per token, retry share as measured on validation.
    High: p95 output (Opus, never run: twice Sonnet's), the smallest ratio, retry share at its
    upper 95% bound. Every batch call is priced as a cache WRITE in both (hits are best-effort)."""
    from eval.m06_eval_projection import call_cost
    from eval.m06_tuning_report import wilson

    key_of = {model: key for key, model in cfg.models.items()}
    out: dict[str, Any] = {}
    for scenario in ("expected", "high"):
        high = scenario == "high"

        def one(key: str, chars: float, *, is_batch: bool, extra_input: int = 0,
                cache: str = "write", high: bool = high) -> Decimal:  # fmt: skip
            s = stats["sonnet" if key == "opus" else key]
            ratio = s["chars_per_input_token_min" if high else "chars_per_input_token_mean"]
            output = s["output_p95" if high else "output_mean"] * (
                2 if high and key == "opus" else 1
            )
            return call_cost(
                prices, cfg.models[key], math.ceil(chars / ratio) + extra_input, output,
                s["prefix_tokens"], cache=cache, batch=is_batch,
            )  # fmt: skip

        lines: dict[str, Decimal] = {}
        for i in items:
            name = i.group.rsplit("_", 1)[0] if i.group.startswith("first_") else i.group
            cost = one(key_of[i.params["model"]], len(i.params["messages"][0]["content"]),
                       is_batch=True)  # fmt: skip
            lines[name] = lines.get(name, Decimal(0)) + cost
        mean_chars = statistics.mean(
            len(i.params["messages"][0]["content"])
            for i in items
            if i.group.startswith("first_haiku")
        )
        n_cases = sum(i.group.startswith("first_haiku") for i in items)
        for policy, (first_key, retry_key) in POLICIES.items():
            s = stats[first_key]
            share = (
                wilson(s["validator_fail"], s["calls"])[1]
                if high
                else s["validator_fail"] / s["calls"]
            )
            n = math.ceil(share * n_cases)
            previous = s["output_p95" if high else "output_mean"]  # the failed draft, resent
            lines[f"retry_{RETRY_OF[policy]}"] = n * one(
                retry_key, mean_chars, is_batch=True, extra_input=previous + ERROR_LIST_TOKENS
            )
        online_calls = len(twin_chars) + math.ceil(
            len(twin_chars) * stats["haiku"]["validator_fail"] / stats["haiku"]["calls"]
        )
        lines["online_haiku"] = online_calls * one(
            "haiku", statistics.mean(twin_chars), is_batch=False
        )
        out[scenario] = {
            "by_line_usd": {k: str(v) for k, v in lines.items()},
            "total_usd": str(sum(lines.values(), Decimal(0))),
        }
    return out


def price_step(ds: str, *, allow_dirty: bool) -> int:
    """No API call and no new read of the test period beyond the prepared request file."""
    from batch.spark import common
    from eval.m06_tuning import load_checkpoint

    cfg = client.AgentConfig.default()
    require_frozen_prompt(cfg)
    prov = common.provenance()
    if prov["git_dirty"] and not allow_dirty:
        raise SystemExit("the working tree has uncommitted code changes: commit, or --allow-dirty")
    out = files(ds)
    sample, users = load_requests(ds)
    results = out["price"].parent
    tuned = json.loads((results / "tuning_val_run.json").read_text())
    calls = load_checkpoint(results / "tuning_val_calls.jsonl")
    stats = {
        key: token_stats(
            [r for r in calls if r["arm"] == "before" and r["config"] == f"{key}_low"],
            tuned["cases"],
        )
        for key in ("haiku", "sonnet")
    }
    system = prompt.system_text(cfg.prompt_version)
    stand_in = SimpleNamespace(as_of_tx_id=0)  # sizing needs only an id for the memo line
    sizing = {i: client.CaseContext(system, u, stand_in) for i, u in users.items()}
    attacks = {a["id"]: a for a in injection.load_attacks(ATTACKS_PATH)}
    items = build_first_items(sample, sizing, attacks, cfg)
    prices = client.load_prices()
    twin_chars = [len(users[i]) for i in sample["injection_pairs"].values()]
    scenarios = project(items, stats, cfg, prices, twin_chars)
    worst: dict[str, Decimal] = {}
    for i in items:
        worst[i.group] = worst.get(i.group, Decimal(0)) + batch.worst_case_usd(prices, i.params)
    doc = {
        **prov,
        "dataset": ds,
        "requests_sha256": sample["requests_sha256"],
        "token_stats_from": "tuning_val_calls.jsonl, before arm (the frozen prompt), validation",
        "token_stats": stats,
        "first_phase_requests": len(items),
        "expected_total_usd": scenarios["expected"]["total_usd"],
        "high_total_usd": scenarios["high"]["total_usd"],
        "scenarios": scenarios,
        "worst_case_by_group_usd": {k: str(v) for k, v in worst.items()},
        "assumptions_not_measured": {
            "opus": "never run: tokens assumed equal to Sonnet's; high uses twice its p95 output",
            "cache": "every batch call priced as a 5-minute cache write",
            "error_list_tokens": ERROR_LIST_TOKENS,
            "retry_input": "the failed reply is counted at its output tokens, thinking included",
            "dollars": "computed from config/prices.yaml, not billed amounts",
        },
    }
    common.write_json(out["price"], doc)
    print(json.dumps(scenarios, indent=1))
    print("largest single group, worst case:", max(worst.values()))
    print(f"wrote {out['price']}")
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("step", choices=("prepare", "price", "run", "score", "render"))
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--spend", action="store_true", help="allow the PAID calls (run)")
    p.add_argument("--max-usd", type=Decimal, default=Decimal("15"))
    p.add_argument("--price-limit", type=Decimal, default=Decimal("12"))
    p.add_argument("--poll-s", type=float, default=60)
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    if args.step == "prepare":
        return prepare(args.ds, allow_dirty=args.allow_dirty)
    if args.step == "price":
        return price_step(args.ds, allow_dirty=args.allow_dirty)
    if args.step == "run":
        return run(
            args.ds, spend=args.spend, max_usd=args.max_usd, price_limit=args.price_limit,
            poll_s=args.poll_s, allow_dirty=args.allow_dirty,
        )  # fmt: skip
    if args.step == "score":
        from eval import m06_eval_score

        return m06_eval_score.main(args.ds, allow_dirty=args.allow_dirty)
    from eval import m06_eval_render

    return m06_eval_render.main(args.ds)


if __name__ == "__main__":
    sys.exit(main())
