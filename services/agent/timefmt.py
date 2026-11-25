"""Canonical timestamp rendering for the agent.

One format, shared by two places that MUST agree: the prompt's evidence-table ``ts`` column
(M06 §2) and validator rule 6's whole-token date/time grounding. If they diverged, every date the
model copied from the table would read as ungrounded. Minute resolution; ``tx_id`` already gives
the exact order, so seconds are not shown.
"""

from __future__ import annotations

from datetime import UTC, datetime


def _dt(event_ts_ms: int) -> datetime:
    return datetime.fromtimestamp(event_ts_ms / 1000, UTC)


def format_ts(event_ts_ms: int) -> str:
    """UTC epoch millis -> 'YYYY-MM-DD HH:MM' (the evidence-table ts column)."""
    return _dt(event_ts_ms).strftime("%Y-%m-%d %H:%M")


def date_token(event_ts_ms: int) -> str:
    """The date half, 'YYYY-MM-DD'; rule 6 grounds whole date tokens against this."""
    return _dt(event_ts_ms).strftime("%Y-%m-%d")


def time_token(event_ts_ms: int) -> str:
    """The time half, 'HH:MM' 24h UTC; rule 6 grounds whole time tokens against this."""
    return _dt(event_ts_ms).strftime("%H:%M")
