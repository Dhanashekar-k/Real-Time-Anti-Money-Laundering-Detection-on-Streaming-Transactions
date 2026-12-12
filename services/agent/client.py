"""The Claude client of the case-draft agent (M06 §3, D11, D27, D61).

One structured-output call per attempt, the real validator between attempts, and three policies
for the one semantic retry:

    single_haiku_retry   Haiku, then Haiku again with the validator's errors appended
    sonnet_only          Sonnet, then Sonnet again with the errors appended
    cascade              Haiku, then SONNET with the errors appended (D27)

Only a validator FAILURE triggers the second attempt. A refusal, a truncation (`max_tokens`) or
text that is not a draft is an `error`: a retry would repeat it, so the case goes to review. The raw
`stop_reason` is kept on every attempt so refusals and truncation stay separable (D61).

The transport is injected: tests pass a fake, so nothing here needs a key or a network. The key is
`AML_ANTHROPIC_API_KEY` and nothing else, passed to the SDK explicitly. Prices come from
`config/prices.yaml`; no number of money is written in this file.
"""

from __future__ import annotations

import dataclasses
import json
import os
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol

import pydantic
import yaml

from services.agent import prompt
from services.agent.models import CaseDraft, Evidence
from services.agent.validator import ValidationError, validate

ROOT = Path(__file__).resolve().parents[2]
KEY_VARIABLE = "AML_ANTHROPIC_API_KEY"
_MILLION = Decimal(1_000_000)


class MissingApiKey(RuntimeError):
    pass


def api_key_from_env(environ: Mapping[str, str] | None = None) -> str:
    """The app's key. Only the app's own variable is read: the Claude Code variable would switch
    that tool's billing and is never touched."""
    key = (os.environ if environ is None else environ).get(KEY_VARIABLE, "")
    if not key:
        raise MissingApiKey(f"{KEY_VARIABLE} is not set")
    return key


# ---- configuration and prices ------------------------------------------------------------------


@dataclass(frozen=True)
class AgentConfig:
    enabled: bool
    sample_rate: float
    workers: int
    policy: str
    prompt_version: str
    frozen_prompt_sha: str | None
    effort: str
    max_tokens: int
    cache_ttl: str
    models: dict[str, str]
    max_attempts: int
    backoff_base_s: int
    stale_after_s: int
    # P2-B00: whether a reviewer is shown the draft's pattern_type (the typology label). It is a
    # low-confidence suggestion (D66), so the default is hidden. The key is read here; the API and
    # the UI do not consume it yet.
    show_pattern_label: bool = False

    @classmethod
    def from_dict(cls, doc: Mapping[str, Any]) -> AgentConfig:
        job = doc["job"]
        return cls(
            enabled=bool(doc["enabled"]),
            sample_rate=float(doc["sample_rate"]),
            workers=int(doc["workers"]),
            policy=str(doc["policy"]),
            prompt_version=str(doc["prompt_version"]),
            frozen_prompt_sha=doc.get("frozen_prompt_sha"),
            effort=str(doc["effort"]),
            max_tokens=int(doc["max_tokens"]),
            cache_ttl=str(doc["cache_ttl"]),
            models=dict(doc["models"]),
            max_attempts=int(job["max_attempts"]),
            backoff_base_s=int(job["backoff_base_s"]),
            stale_after_s=int(job["stale_after_s"]),
            show_pattern_label=bool(doc.get("show_pattern_label", False)),
        )

    @classmethod
    def default(cls, path: Path | None = None) -> AgentConfig:
        path = path or ROOT / "config" / "agent.yaml"
        return cls.from_dict(yaml.safe_load(path.read_text()))

    def replace(self, **changes: Any) -> AgentConfig:
        return dataclasses.replace(self, **changes)


class Prices:
    """USD per million tokens from `config/prices.yaml`, as exact `Decimal`s."""

    def __init__(self, doc: Mapping[str, Any]) -> None:
        self._batch = Decimal(str(doc["batch_multiplier"]))
        self._models = {name: self._read(entry) for name, entry in doc["models"].items()}

    @classmethod
    def _read(cls, entry: Mapping[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {k: Decimal(str(v)) for k, v in entry.items() if k != "long_prompt"}
        if "long_prompt" in entry:
            lp = entry["long_prompt"]
            out["long_prompt"] = {
                "threshold_tokens": int(lp["threshold_tokens"]),
                **{k: Decimal(str(v)) for k, v in lp.items() if k != "threshold_tokens"},
            }
        return out

    def rates(self, model: str) -> dict[str, Decimal]:
        """The base per-MTok rates of `model`; KeyError for a model with no price."""
        return {k: v for k, v in self._models[model].items() if k != "long_prompt"}

    def cost(self, model: str, usage: Any, *, batch: bool = False) -> Decimal:
        entry = self._models[model]
        read = usage.cache_read_input_tokens or 0
        written = usage.cache_creation_input_tokens or 0
        prompt_tokens = usage.input_tokens + read + written
        long_prompt = entry.get("long_prompt")
        r = (
            long_prompt
            if long_prompt and prompt_tokens > long_prompt["threshold_tokens"]
            else entry
        )
        breakdown = getattr(usage, "cache_creation", None)
        one_hour = (getattr(breakdown, "ephemeral_1h_input_tokens", 0) or 0) if breakdown else 0
        five_min = written - one_hour
        total = (
            usage.input_tokens * r["input"]
            + usage.output_tokens * r["output"]
            + read * r["cache_read"]
            + five_min * r["cache_write_5m"]
            + one_hour * r["cache_write_1h"]
        )
        if batch:
            total *= self._batch
        return (total / _MILLION).quantize(Decimal("0.000001"))


def load_prices(path: Path | None = None) -> Prices:
    path = path or ROOT / "config" / "prices.yaml"
    return Prices(yaml.safe_load(path.read_text()))


# ---- the request -------------------------------------------------------------------------------


def _schema() -> dict[str, Any]:
    return json.loads((ROOT / "contracts" / "agent_output.schema.json").read_text())


def build_request(
    *, model: str, system: str, messages: Sequence[Mapping[str, Any]], cfg: AgentConfig
) -> dict[str, Any]:
    """One Messages request: structured output from the contract schema, cache control on the
    system block, ONE explicit effort. No temperature, no thinking setting (each model keeps its
    default), no tools, no fallbacks (D61)."""
    cache: dict[str, str] = {"type": "ephemeral"}
    if cfg.cache_ttl != "5m":
        cache["ttl"] = cfg.cache_ttl
    return {
        "model": model,
        "max_tokens": cfg.max_tokens,
        "system": [{"type": "text", "text": system, "cache_control": cache}],
        "messages": [dict(m) for m in messages],
        "output_config": {
            "effort": cfg.effort,
            "format": {"type": "json_schema", "schema": _schema()},
        },
    }


class Transport(Protocol):
    def create(self, request: dict[str, Any]) -> Any: ...


class AnthropicTransport:
    """The real transport: the Anthropic SDK with its own retries for 429 and 5xx."""

    def __init__(self, api_key: str) -> None:
        import anthropic

        self._client = anthropic.Anthropic(api_key=api_key)

    def create(self, request: dict[str, Any]) -> Any:
        return self._client.messages.create(**request)


def transport_from_env() -> AnthropicTransport:
    return AnthropicTransport(api_key_from_env())


# ---- attempts and policies ---------------------------------------------------------------------


@dataclass(frozen=True)
class CaseContext:
    system: str
    user: str
    evidence: Evidence


@dataclass(frozen=True)
class Attempt:
    attempt: int  # 1 = first call, 2 = the semantic retry
    model: str
    status: str  # pass | fail | error
    draft: CaseDraft | None
    raw_text: str | None
    errors: list[dict[str, Any]]  # [{rule, code, message}], JSON-ready
    stop_reason: str | None
    input_tokens: int
    output_tokens: int
    cache_read_tokens: int
    cache_creation_tokens: int
    latency_ms: int
    cost_usd: Decimal
    request_id: str | None


@dataclass(frozen=True)
class CaseResult:
    attempts: list[Attempt]
    final_status: str  # pass | needs_review
    final_draft: CaseDraft | None
    cost_usd: Decimal
    reached_sonnet: bool = field(default=False)


def _error(code: str, message: str) -> list[dict[str, Any]]:
    return [{"rule": None, "code": code, "message": message}]


OnAttempt = Callable[[Attempt], None]


def attempt_messages(ctx: CaseContext, prior: Attempt | None) -> list[dict[str, Any]]:
    """The turns of one attempt: the case, and on a retry the failed reply and its errors."""
    messages: list[dict[str, Any]] = [{"role": "user", "content": ctx.user}]
    if prior is not None:
        failed = [ValidationError(**e) for e in prior.errors]
        messages += [
            {"role": "assistant", "content": prior.raw_text},
            {"role": "user", "content": prompt.render_retry(failed)},
        ]
    return messages


def read_reply(
    response: Any,
    ctx: CaseContext,
    prices: Prices,
    *,
    model: str,
    number: int,
    latency_ms: int,
    batch: bool = False,
) -> Attempt:
    """Parse, validate and cost one reply, however it arrived (online, or a batch result)."""
    text = "".join(b.text for b in response.content if getattr(b, "type", None) == "text") or None
    stop = response.stop_reason
    usage = response.usage
    draft: CaseDraft | None = None
    errors: list[dict[str, Any]] = []
    if stop in ("refusal", "max_tokens"):
        status = "error"
        errors = _error(f"stop_reason_{stop}", f"the model stopped with {stop}")
    else:
        try:
            draft = CaseDraft.model_validate(json.loads(text or ""))
        except (ValueError, pydantic.ValidationError) as exc:  # json errors are ValueErrors
            status = "error"
            errors = _error("schema_invalid", f"the reply is not a valid draft: {exc}")
        else:
            found = validate(draft, ctx.evidence)
            errors = [dataclasses.asdict(e) for e in found]
            status = "fail" if found else "pass"
    return Attempt(
        attempt=number,
        model=model,
        status=status,
        draft=draft,
        raw_text=text,
        errors=errors,
        stop_reason=stop,
        input_tokens=usage.input_tokens,
        output_tokens=usage.output_tokens,
        cache_read_tokens=usage.cache_read_input_tokens or 0,
        cache_creation_tokens=usage.cache_creation_input_tokens or 0,
        latency_ms=latency_ms,
        cost_usd=prices.cost(model, usage, batch=batch),
        request_id=getattr(response, "_request_id", None),
    )


def _attempt(
    transport: Transport,
    ctx: CaseContext,
    prices: Prices,
    cfg: AgentConfig,
    *,
    model: str,
    number: int,
    prior: Attempt | None,
) -> Attempt:
    request = build_request(
        model=model, system=ctx.system, messages=attempt_messages(ctx, prior), cfg=cfg
    )
    started = time.monotonic()
    response = transport.create(request)
    latency_ms = int((time.monotonic() - started) * 1000)
    return read_reply(response, ctx, prices, model=model, number=number, latency_ms=latency_ms)


def _run(
    transport: Transport,
    ctx: CaseContext,
    prices: Prices,
    cfg: AgentConfig,
    first: str,
    second: str,
    on_attempt: OnAttempt | None,
) -> CaseResult:
    """`on_attempt` sees each attempt as soon as its call returns, before any later call."""
    attempts = [_attempt(transport, ctx, prices, cfg, model=first, number=1, prior=None)]
    if on_attempt is not None:
        on_attempt(attempts[0])
    if attempts[0].status == "fail":  # only a validator failure is worth another try
        attempts.append(
            _attempt(transport, ctx, prices, cfg, model=second, number=2, prior=attempts[0])
        )
        if on_attempt is not None:
            on_attempt(attempts[1])
    last = attempts[-1]
    passed = last.status == "pass"
    return CaseResult(
        attempts=attempts,
        final_status="pass" if passed else "needs_review",
        final_draft=last.draft if passed else None,
        cost_usd=sum((a.cost_usd for a in attempts), Decimal(0)),
        reached_sonnet=any(a.model == cfg.models["sonnet"] for a in attempts),
    )


def single_haiku_retry(
    transport: Transport,
    ctx: CaseContext,
    prices: Prices,
    cfg: AgentConfig,
    *,
    on_attempt: OnAttempt | None = None,
) -> CaseResult:
    haiku = cfg.models["haiku"]
    return _run(transport, ctx, prices, cfg, haiku, haiku, on_attempt)


def sonnet_only(
    transport: Transport,
    ctx: CaseContext,
    prices: Prices,
    cfg: AgentConfig,
    *,
    on_attempt: OnAttempt | None = None,
) -> CaseResult:
    sonnet = cfg.models["sonnet"]
    return _run(transport, ctx, prices, cfg, sonnet, sonnet, on_attempt)


def cascade(
    transport: Transport,
    ctx: CaseContext,
    prices: Prices,
    cfg: AgentConfig,
    *,
    on_attempt: OnAttempt | None = None,
) -> CaseResult:
    haiku, sonnet = cfg.models["haiku"], cfg.models["sonnet"]
    return _run(transport, ctx, prices, cfg, haiku, sonnet, on_attempt)


POLICIES: dict[str, Callable[..., CaseResult]] = {
    "single_haiku_retry": single_haiku_retry,
    "sonnet_only": sonnet_only,
    "cascade": cascade,
}
