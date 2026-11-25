"""The request text of the agent (M06 §2): the owner's system prompt and the user message.

The user message is a Jinja template (`prompts/user_v1.jinja`): the subject, the alert summary and
the evidence as a compact table inside one delimited data block. Every timestamp goes through
`timefmt.format_ts`, the renderer the validator's rule 6 grounds against, and the `amount_usd`
column is the edge's `amount_usd_cents` shown as plain dollars with two decimals: the same amount
basis the validator checks (D61). Nothing here reads a database; `drafts.py` loads the alerts.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import jinja2

from services.agent import timefmt
from services.agent.models import Evidence
from services.agent.validator import ValidationError

PROMPT_VERSION = "v1"
PROMPTS_DIR = Path(__file__).resolve().parent / "prompts"
MAX_ALERTS_SHOWN = 5


@dataclass(frozen=True)
class AlertSummary:
    """What the scoring model said about one alerted transaction (no account ids in it)."""

    tx_id: int
    score: float
    top_contribs: list[dict[str, Any]]  # [{feature, value, contribution}], as stored on the alert


def _usd(cents: int) -> str:
    """Integer cents as dollars with two decimals and no separator; no float is involved."""
    return f"{cents // 100}.{cents % 100:02d}"


def _num(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return str(int(value))
    if isinstance(value, int):
        return str(value)
    return f"{float(value):.6g}"


def _features(contribs: Sequence[dict[str, Any]]) -> str:
    if not contribs:
        return "none recorded"
    return ", ".join(
        f"{c['feature']}={_num(c.get('value'))} ({float(c['contribution']):+.3f})" for c in contribs
    )


def _profile(profile: dict[str, Any]) -> str:
    return ", ".join(f"{name}={_num(value)}" for name, value in profile.items())


def _env() -> jinja2.Environment:
    env = jinja2.Environment(
        loader=jinja2.FileSystemLoader(PROMPTS_DIR),
        undefined=jinja2.StrictUndefined,
        autoescape=False,  # plain text for a model, not HTML
        trim_blocks=True,
        lstrip_blocks=True,
        keep_trailing_newline=True,
    )
    env.filters.update(
        usd=_usd,
        ts=timefmt.format_ts,
        score=lambda s: f"{float(s):.4f}",
        features=_features,
        profile=_profile,
    )
    return env


def system_text(version: str = PROMPT_VERSION) -> str:
    """The system prompt, verbatim from the owner's file."""
    return (PROMPTS_DIR / f"system_{version}.md").read_text()


def render_user(
    evidence: Evidence,
    alerts: Sequence[AlertSummary],
    alerts_total: int | None = None,
    version: str = PROMPT_VERSION,
) -> str:
    """The user message of one case. The alert summary shows the latest alerts first."""
    total = len(alerts) if alerts_total is None else alerts_total
    latest = sorted(alerts, key=lambda a: a.tx_id, reverse=True)[:MAX_ALERTS_SHOWN]
    subject = evidence.nodes[0]  # the subject is ACCT-1 and always the first node (aliasing order)
    return (
        _env()
        .get_template(f"user_{version}.jinja")
        .render(
            subject=subject.account,
            subject_bank=subject.bank,
            alerts=latest,
            alerts_total=total,
            as_of_tx_id=evidence.as_of_tx_id,
            as_of_ts_ms=evidence.as_of_ts_ms,
            truncated=evidence.truncated,
            total_edges=evidence.total_edges,
            edges=evidence.edges,
            nodes=evidence.nodes,
        )
    )


def render_retry(errors: Sequence[ValidationError]) -> str:
    """The follow-up user message of the one semantic retry: the validator's findings, verbatim."""
    lines = "\n".join(f"- {e.message}" for e in errors)
    return (
        "The validator rejected your draft for these reasons:\n"
        f"{lines}\n"
        "Return a corrected draft that fixes every item above, using only the evidence."
    )
