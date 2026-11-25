"""What the agent reads from and writes to the case store (M06 §3, §5; contract 2.2, D63).

The worker connects as `aml_service`; nothing here is reachable from the API. Draft rows keep the
raw `stop_reason` of every call next to the tokens and cost, so a refusal (schema) and a
truncation (`max_tokens`) can be told apart in the eval.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from psycopg.types.json import Jsonb

from services.agent.client import Attempt
from services.agent.prompt import MAX_ALERTS_SHOWN, AlertSummary

ACTOR = "system:agent"
_STATUS_ACTION = {"ready": "draft_created", "needs_review": "draft_needs_review"}


def store_attempts(
    conn: Any, case_id: int, prompt_version: str, attempts: Sequence[Attempt]
) -> None:
    """One `case_drafts` row per attempt, in order."""
    for a in attempts:
        conn.execute(
            "INSERT INTO case_drafts (case_id, attempt, model, prompt_version, draft, "
            "validator_status, validator_errors, input_tokens, output_tokens, cache_read_tokens, "
            "latency_ms, cost_usd, stop_reason) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                case_id,
                a.attempt,
                a.model,
                prompt_version,
                Jsonb(a.draft.model_dump(mode="json")) if a.draft is not None else None,
                a.status,
                Jsonb(a.errors),
                a.input_tokens,
                a.output_tokens,
                a.cache_read_tokens,
                a.latency_ms,
                a.cost_usd,
                a.stop_reason,
            ),
        )


def load_alert_summaries(
    conn: Any, case_id: int, limit: int = MAX_ALERTS_SHOWN
) -> tuple[list[AlertSummary], int]:
    """The latest `limit` alerts of the case (score and stored top contributions) and the total."""
    rows = conn.execute(
        "SELECT tx_id, score, top_contribs FROM alerts WHERE case_id = %s "
        "ORDER BY tx_id DESC LIMIT %s",
        (case_id, limit),
    ).fetchall()
    total = conn.execute("SELECT count(*) FROM alerts WHERE case_id = %s", (case_id,)).fetchone()[0]
    return [AlertSummary(tx_id, float(score), list(top)) for tx_id, score, top in rows], total


def finish_case(conn: Any, case_id: int, status: str, payload: dict[str, Any]) -> None:
    """Set the case to `ready` (a draft passed) or `needs_review` and leave an audit row."""
    if status not in _STATUS_ACTION:
        raise ValueError(f"the agent sets a case to ready or needs_review, not {status!r}")
    conn.execute(
        "UPDATE cases SET status = %s, updated_at = now() WHERE case_id = %s", (status, case_id)
    )
    conn.execute(
        "INSERT INTO audit_log (case_id, actor, action, payload) VALUES (%s, %s, %s, %s)",
        (case_id, ACTOR, _STATUS_ACTION[status], Jsonb(payload)),
    )
