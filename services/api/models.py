"""Request and response shapes of the review API (M07 §1); the UI's TypeScript types follow them.

What a mode withholds is decided HERE, on the server: a `baseline` case has no `draft`, no graph
`nodes`, and no `feature_values` or `top_contribs` in its alerts (they are `null`), not merely
hidden by the page. `tests/integration/test_api.py` asserts it on the wire.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

Mode = Literal["baseline", "assisted"]
Decision = Literal["escalate", "dismiss"]

# contracts/postgres_schema.sql 2.3 (D69): the database checks them too
REASON_CODES: dict[str, tuple[str, ...]] = {
    "escalate": ("layering_pattern", "structuring", "unexplained_flow", "other_suspicious"),
    "dismiss": (
        "legitimate_activity",
        "internal_transfer",
        "insufficient_evidence",
        "other_benign",
    ),
}


class _Out(BaseModel):
    model_config = ConfigDict(extra="forbid")


class CaseRow(_Out):
    case_id: int
    bank_id: str
    subject: str  # the account's alias, as in the evidence and the draft ("ACCT-1")
    case_day: date
    status: str
    max_score: float
    n_alerts: int
    created_at: datetime
    # study only (null elsewhere): the mode the SERVER shows this case in, its place, practice
    mode: Mode | None = None
    position: int | None = None
    practice: bool | None = None


class CaseList(_Out):
    cases: list[CaseRow]
    next_cursor: str | None


class AlertOut(_Out):
    tx_id: int
    event_ts_ms: int
    sender: str
    receiver: str
    amount_usd_cents: int
    score: float
    threshold: float
    threshold_version: str
    model_version: str
    # withheld (null) in baseline mode
    feature_values: dict[str, Any] | None = None
    top_contribs: list[dict[str, Any]] | None = None


class NodeOut(_Out):
    account: str
    bank: str
    hop: int
    profile: dict[str, Any] | None = None


class EdgeOut(_Out):
    tx_id: int
    event_ts_ms: int
    sender: str
    receiver: str
    amount_usd_cents: int
    payment_currency: str
    receiving_currency: str
    payment_format: str
    alerted: bool


class EvidenceOut(_Out):
    as_of_ts_ms: int | None
    truncated: bool
    total_edges: int | None
    edges: list[EdgeOut]
    nodes: list[NodeOut] | None  # null in baseline mode: there is no graph


class FindingOut(_Out):
    statement: str
    tx_ids: list[int]
    accounts: list[str]
    amounts_usd: list[float]


class DraftOut(_Out):
    draft_id: int
    model: str
    prompt_version: str
    created_at: datetime
    validator_status: str
    validator_errors: list[Any]
    # the text the reviewer edits and the text `edit_distance_ratio` is measured against
    narrative: str
    summary: str
    pattern_type: str
    pattern_rationale: str
    findings: list[FindingOut]
    open_questions: list[str]
    evidence_limitations: str
    # D66: the label is a low-confidence SUGGESTION; the validator does not read these two fields
    unverified_fields: list[str] = ["open_questions", "evidence_limitations"]


class AuditOut(_Out):
    at: datetime
    actor: str
    action: str
    payload: dict[str, Any]


class CaseDetail(_Out):
    case_id: int
    bank_id: str
    subject: str
    case_day: date
    status: str
    max_score: float
    created_at: datetime
    ui_mode: Mode  # the mode the server applied, whatever `?mode=` said
    mode_forced: bool  # true when an assignment decided it (the study)
    practice: bool | None = None
    position: int | None = None
    alerts: list[AlertOut]
    evidence: EvidenceOut | None
    draft: DraftOut | None  # null in baseline mode, and when the case has no draft
    audit: list[AuditOut]
    decided: bool
    reason_codes: dict[str, list[str]] = {k: list(v) for k, v in REASON_CODES.items()}


class DecisionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    decision: Decision
    reason_code: str
    edited_narrative: str | None = Field(default=None, max_length=20_000)
    reviewer: str | None = None  # optional; must equal the X-Reviewer header when given
    ui_mode: Mode | None = None  # optional; the server's mode wins
    view_started_at: datetime | None = None  # accepted and ignored: the server's view_start is used


class DecisionOut(_Out):
    decision_id: int
    case_id: int
    decided_at: datetime
    view_started_at: datetime
    ui_mode: Mode
    edit_distance_ratio: float | None


class StudyEventIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    case_id: int
    reviewer: str
    ui_mode: Mode | None = None
    event: Literal["view_start", "decision"]


class StudyEventOut(_Out):
    case_id: int
    reviewer: str
    ui_mode: Mode
    event: str
    at: datetime


class LikertIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    trusted_summary: int = Field(ge=1, le=5)
    graph_helped: int = Field(ge=1, le=5)
    would_use: int = Field(ge=1, le=5)
