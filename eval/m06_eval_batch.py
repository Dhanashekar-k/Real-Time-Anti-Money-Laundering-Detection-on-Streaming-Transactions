"""M06 eval: the paid calls through the Message Batches API, under a hard spend ceiling (D66).

A submitted batch cannot be stopped from spending, so the ceiling is enforced BEFORE submitting: a
group goes only when what is spent, plus the worst case of everything in flight, plus the group's
own worst case (every reply uses all of `max_tokens`, every call writes the cache, the input is
over-counted) is within `--max-usd`. Otherwise it waits for real costs to replace reservations.

Restart-safe: the state file is written before and after each submission, so a rerun collects what
was submitted and submits nothing twice; a submission with no recorded batch id stops every later
run until a human has looked. Batch creation is never retried by the SDK. Every result is appended
once to the calls file with its cost at the batch rate (errored and expired requests: no cost).
"""

from __future__ import annotations

import json
import math
import re
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Protocol

from services.agent import client

CHARS_PER_TOKEN_FLOOR = 1.3  # below every measured ratio (about 1.5): more tokens, the safe side
INPUT_MARGIN_TOKENS = 4000
_CUSTOM_ID = re.compile(r"[a-zA-Z0-9_-]{1,64}")


class InterruptedSubmission(RuntimeError):
    pass


@dataclass(frozen=True)
class Item:
    custom_id: str
    group: str
    params: dict[str, Any]  # one Messages request, as client.build_request makes it

    def __post_init__(self) -> None:
        if not _CUSTOM_ID.fullmatch(self.custom_id):
            raise ValueError(f"custom_id {self.custom_id!r} is not [a-zA-Z0-9_-] of at most 64")


@dataclass(frozen=True)
class Outcome:
    stopped: str | None


class BatchApi(Protocol):
    def create(self, requests: list[dict[str, Any]]) -> str: ...
    def ended(self, batch_id: str) -> bool: ...
    def results(self, batch_id: str) -> Iterable[tuple[str, str, dict | None, str | None]]:
        """(custom_id, succeeded|errored|canceled|expired, message or None, error or None)."""
        ...


class AnthropicBatchApi:
    def __init__(self, api_key: str) -> None:
        import anthropic

        self._submit = anthropic.Anthropic(api_key=api_key, max_retries=0)
        self._read = anthropic.Anthropic(api_key=api_key, max_retries=5)

    def create(self, requests: list[dict[str, Any]]) -> str:
        return self._submit.messages.batches.create(requests=requests).id

    def ended(self, batch_id: str) -> bool:
        return self._read.messages.batches.retrieve(batch_id).processing_status == "ended"

    def results(self, batch_id: str) -> Iterable[tuple[str, str, dict | None, str | None]]:
        for line in self._read.messages.batches.results(batch_id):
            result = line.result
            if result.type == "succeeded":
                yield line.custom_id, "succeeded", result.message.model_dump(mode="json"), None
            else:
                detail = getattr(result, "error", None)
                yield line.custom_id, result.type, None, None if detail is None else str(detail)


def namespace(message: Mapping[str, Any]) -> SimpleNamespace:
    """A stored message dict, shaped like the SDK's object (for `client.read_reply`)."""
    usage = dict(message["usage"])
    breakdown = usage.get("cache_creation")
    usage["cache_creation"] = SimpleNamespace(**breakdown) if breakdown else None
    return SimpleNamespace(
        content=[SimpleNamespace(**b) for b in message["content"]],
        stop_reason=message["stop_reason"],
        usage=SimpleNamespace(**usage),
    )


def worst_case_usd(
    prices: client.Prices, params: Mapping[str, Any], *, batch: bool = True
) -> Decimal:
    chars = sum(len(m["content"]) for m in params["messages"])
    usage = SimpleNamespace(
        input_tokens=math.ceil(chars / CHARS_PER_TOKEN_FLOOR) + INPUT_MARGIN_TOKENS,
        output_tokens=params["max_tokens"],
        cache_read_input_tokens=0,
        cache_creation_input_tokens=math.ceil(
            len(params["system"][0]["text"]) / CHARS_PER_TOKEN_FLOOR
        ),
        cache_creation=None,
    )
    return prices.cost(params["model"], usage, batch=batch)


def load_rows(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def append_row(path: Path, row: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as fh:
        fh.write(json.dumps(row, sort_keys=True, ensure_ascii=False) + "\n")


def spent_usd(rows: Sequence[Mapping[str, Any]]) -> Decimal:
    return sum((Decimal(r["cost_usd"]) for r in rows), Decimal(0))


def _save(path: Path, state: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n")
    tmp.replace(path)


def run_items(
    api: BatchApi,
    items: Sequence[Item],
    prices: client.Prices,
    *,
    state_path: Path,
    calls_path: Path,
    max_usd: Decimal,
    poll_s: float = 60,
    sleep: Callable[[float], None] = time.sleep,
    log: Callable[..., None] = print,
) -> Outcome:
    """Submit, wait for and record every item not recorded yet."""
    by_id = {i.custom_id: i for i in items}
    if len(by_id) != len(items):
        raise ValueError("custom ids are not unique")
    state = json.loads(state_path.read_text()) if state_path.exists() else {"batches": []}
    if stuck := [b for b in state["batches"] if b["status"] == "submitting"]:
        raise InterruptedSubmission(
            f"the submission of group {stuck[0]['group']!r} has no recorded batch id: it may or "
            f"may not exist. List the batches in the Console, then edit {state_path.name}"
        )
    recorded = {r["custom_id"] for r in load_rows(calls_path)}
    submitted = {c for b in state["batches"] for c in b["custom_ids"]}
    pending: dict[str, list[Item]] = {}
    for i in items:
        if i.custom_id not in recorded and i.custom_id not in submitted:
            pending.setdefault(i.group, []).append(i)

    while True:
        open_batches = [b for b in state["batches"] if b["status"] == "submitted"]
        spent = spent_usd(load_rows(calls_path))
        reserved = sum((Decimal(b["worst_usd"]) for b in open_batches), Decimal(0))
        for group in list(pending):
            todo = pending[group]
            worst = sum((worst_case_usd(prices, i.params) for i in todo), Decimal(0))
            if spent + reserved + worst > max_usd:
                continue
            entry = {
                "group": group, "custom_ids": [i.custom_id for i in todo], "batch_id": None,
                "status": "submitting", "worst_usd": str(worst),
            }  # fmt: skip
            state["batches"].append(entry)
            _save(state_path, state)
            entry["batch_id"] = api.create(
                [{"custom_id": i.custom_id, "params": i.params} for i in todo]
            )
            entry["status"] = "submitted"
            _save(state_path, state)
            reserved += worst
            del pending[group]
            log(f"submitted {group}: {len(todo)} requests as {entry['batch_id']}, worst ${worst}")

        open_batches = [b for b in state["batches"] if b["status"] == "submitted"]
        if not open_batches:
            if pending:
                return Outcome(
                    f"not submitted, over the ${max_usd} ceiling with ${spent} spent: "
                    f"{sorted(pending)}"
                )
            return Outcome(None)
        collected = False
        for entry in open_batches:
            if not api.ended(entry["batch_id"]):
                continue
            seen = {r["custom_id"] for r in load_rows(calls_path)}
            for custom_id, kind, message, error in api.results(entry["batch_id"]):
                if custom_id in seen:
                    continue
                model = by_id[custom_id].params["model"]
                cost = Decimal(0)
                if message is not None:
                    cost = prices.cost(model, namespace(message).usage, batch=True)
                append_row(
                    calls_path,
                    {
                        "custom_id": custom_id, "group": entry["group"], "model": model,
                        "mode": "batch", "batch_id": entry["batch_id"], "result_type": kind,
                        "message": message, "error": error, "cost_usd": str(cost),
                    },
                )  # fmt: skip
            entry["status"] = "collected"
            _save(state_path, state)
            collected = True
            log(f"collected {entry['group']}: spent ${spent_usd(load_rows(calls_path))}")
        if not collected:
            sleep(poll_s)
