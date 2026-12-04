"""A reviewer's view of a case and their decision on it, written as `aml_api` (M07 §1, D72).

There is no HTTP layer yet; the API of M07 §1 calls these when it exists. Every statement runs
inside `db.tenant_tx` on an `aml_api` pool, so row-level security decides what the reviewer can see
and write. The decision, the case's `decided` status and the audit row are one transaction.

The database stamps every time. `view_started_at` is the time of the reviewer's own latest
`view_start` event on the case, never a time the caller gives: it bounds which alerts the decision
covers in a later training set (D70). The reviewer's edited narrative and its `edit_distance_ratio`
against the draft are written when the HTTP layer (services/api, M10 B1) passes them; without them
both stay NULL. With `study_event=True` the decision also writes its own `study_events` row, in the
same transaction, so the study's decision time is the server's.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

from psycopg import errors
from psycopg.types.json import Jsonb

from services.common import db


class DecisionError(RuntimeError):
    """The write was refused; nothing was written."""


class CaseNotFound(DecisionError):
    """No such case in the reviewer's bank (HTTP 404)."""


class AlreadyDecided(DecisionError):
    """A case is decided once (HTTP 409)."""


class NoViewStart(DecisionError):
    """The reviewer never opened the case."""


class DraftNotShowable(DecisionError):
    """The cited draft is not a validator-passed draft of this case."""


@dataclass(frozen=True)
class Recorded:
    decision_id: int
    decided_at: datetime
    view_started_at: datetime


def _status(conn: Any, case_id: int, *, lock: bool) -> str:
    row = conn.execute(
        "SELECT status FROM cases WHERE case_id = %s" + (" FOR UPDATE" if lock else ""),
        (case_id,),
    ).fetchone()
    if row is None:
        raise CaseNotFound(f"case {case_id} does not exist for this bank")
    return str(row[0])


def record_view_start(
    pool: Any,
    *,
    bank_id: str,
    role: str,
    reviewer: str,
    case_id: int,
    ui_mode: str = "assisted",
) -> datetime:
    """The reviewer opened the case now. Returns the database's time of the event."""
    with db.tenant_tx(pool, bank_id, role, reviewer) as conn:
        _status(conn, case_id, lock=False)
        return conn.execute(
            "INSERT INTO study_events (case_id, reviewer, ui_mode, event) "
            "VALUES (%s, %s, %s, 'view_start') RETURNING at",
            (case_id, reviewer, ui_mode),
        ).fetchone()[0]


def record_decision(
    pool: Any,
    *,
    bank_id: str,
    role: str,
    reviewer: str,
    case_id: int,
    decision: str,
    reason_code: str,
    draft_id: int | None,
    ui_mode: str = "assisted",
    edited_narrative: str | None = None,
    edit_distance_ratio: float | None = None,
    study_event: bool = False,
) -> Recorded:
    """Decide a case once: `decisions`, `cases.status` and `audit_log` in one transaction.

    The decision and reason codes are checked by the database (contract 2.3).
    """
    try:
        with db.tenant_tx(pool, bank_id, role, reviewer) as conn:
            # the row lock makes a second decider wait here and then see `decided`
            if _status(conn, case_id, lock=True) == "decided":
                raise AlreadyDecided(f"case {case_id} is already decided")
            viewed = conn.execute(
                "SELECT max(at) FROM study_events "
                "WHERE case_id = %s AND reviewer = %s AND event = 'view_start'",
                (case_id, reviewer),
            ).fetchone()[0]
            if viewed is None:
                raise NoViewStart(f"{reviewer} has no view_start on case {case_id}")
            if draft_id is not None:
                shown = conn.execute(
                    "SELECT 1 FROM case_drafts "
                    "WHERE draft_id = %s AND case_id = %s AND validator_status = 'pass'",
                    (draft_id, case_id),
                ).fetchone()
                if shown is None:
                    raise DraftNotShowable(
                        f"draft {draft_id} is not a passed draft of case {case_id}"
                    )
            decision_id, decided_at = conn.execute(
                "INSERT INTO decisions (case_id, reviewer, decision, reason_code, draft_id, "
                "ui_mode, view_started_at, edited_narrative, edit_distance_ratio) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
                "RETURNING decision_id, decided_at",
                (
                    case_id, reviewer, decision, reason_code, draft_id, ui_mode, viewed,
                    edited_narrative, edit_distance_ratio,
                ),
            ).fetchone()  # fmt: skip
            if study_event:
                conn.execute(
                    "INSERT INTO study_events (case_id, reviewer, ui_mode, event) "
                    "VALUES (%s, %s, %s, 'decision')",
                    (case_id, reviewer, ui_mode),
                )
            conn.execute(
                "UPDATE cases SET status = 'decided', updated_at = now() WHERE case_id = %s",
                (case_id,),
            )
            conn.execute(
                "INSERT INTO audit_log (case_id, bank_id, actor, action, payload) "
                "VALUES (%s, %s, %s, 'decision_made', %s)",
                (
                    case_id,
                    bank_id,
                    f"reviewer:{reviewer}",
                    Jsonb(
                        {
                            "decision_id": decision_id,
                            "decision": decision,
                            "reason_code": reason_code,
                            "draft_id": draft_id,
                            "ui_mode": ui_mode,
                            "edited": edited_narrative is not None,
                        }
                    ),
                ),
            )
    except errors.UniqueViolation as exc:
        raise AlreadyDecided(f"case {case_id} is already decided") from exc
    return Recorded(decision_id, decided_at, viewed)
