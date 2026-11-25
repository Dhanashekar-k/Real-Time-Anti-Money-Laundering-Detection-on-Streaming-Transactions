"""Typed shapes the validator, the client and the eval share.

`CaseDraft` mirrors `contracts/agent_output.schema.json` (a test pins the field names, the
required list and the enum against the file; the contract is the source). `Evidence` is the
ALIASED evidence of one case, the object the validator checks a draft against (D26: the validator
works on aliased text against aliased evidence). The evidence builder (step 4) produces it.

Money: an edge carries ONE amount, `amount_usd_cents`, the USD cents of the amount the sender paid
(`amount_paid_usd_cents` of the raw table). It is the single `amount_usd` column of the prompt's
edge table (M06 §2), so it is the only amount the model sees and the only one a draft can cite.
For a cross-currency transaction the received side differs and is not in the evidence.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

# Same order as the enum in contracts/agent_output.schema.json (test_models_match_contract).
PatternType = Literal[
    "FAN_OUT",
    "FAN_IN",
    "CYCLE",
    "GATHER_SCATTER",
    "SCATTER_GATHER",
    "STACK",
    "BIPARTITE",
    "RANDOM",
    "NONE_EVIDENT",
]
PATTERN_TYPES: tuple[str, ...] = (
    "FAN_OUT",
    "FAN_IN",
    "CYCLE",
    "GATHER_SCATTER",
    "SCATTER_GATHER",
    "STACK",
    "BIPARTITE",
    "RANDOM",
    "NONE_EVIDENT",
)


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Finding(_Strict):
    statement: str
    tx_ids: list[int]
    accounts: list[str]
    amounts_usd: list[float]


class CaseDraft(_Strict):
    summary: str
    pattern_type: PatternType
    pattern_rationale: str
    findings: list[Finding]
    open_questions: list[str]
    evidence_limitations: str


class Node(_Strict):
    account: str  # alias, e.g. "ACCT-3"
    bank: str  # alias, e.g. "BANK-2"
    hop: int  # 0 = the subject or the counterparty of an alerted tx; 1, 2 = rings outwards
    profile: dict[str, Any] | None = None  # from the alert's stored feature vector


class Edge(_Strict):
    tx_id: int
    event_ts_ms: int  # UTC epoch millis
    sender: str  # account alias
    receiver: str  # account alias
    amount_usd_cents: int  # the paid side (see the module docstring)
    payment_currency: str
    receiving_currency: str
    payment_format: str
    alerted: bool


class Evidence(_Strict):
    as_of_tx_id: int
    as_of_ts_ms: int
    nodes: list[Node]
    edges: list[Edge]
    truncated: bool = False
    total_edges: int | None = None
