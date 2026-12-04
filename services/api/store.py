"""The API's reads, all inside `db.tenant_tx` as `aml_api` (CLAUDE.md rule 11).

Nothing here builds a tenant setting or a SQL string from a request value: tenant context goes
through `tenant_tx`'s bound parameters, and every statement below uses `%s` placeholders. A mode
(`baseline`) is applied HERE, to what is read, so the page never receives what it must not show.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

from psycopg.rows import dict_row
from rapidfuzz.distance import Levenshtein

from services.api import models
from services.common import db


def narrative_text(draft: dict[str, Any]) -> str:
    """The text a reviewer edits: the draft's summary and its pattern rationale. The ratio of an
    edit is measured against exactly this string."""
    return f"{draft['summary'].strip()}\n\n{draft['pattern_rationale'].strip()}"


def edit_distance_ratio(original: str, edited: str) -> float:
    """Normalized Levenshtein distance in [0, 1]: 0 identical, 1 nothing in common."""
    return float(Levenshtein.normalized_distance(original, edited))


def _all(conn: Any, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(sql, params)
        return list(cur.fetchall())


def has_study_overlay(pool: Any) -> bool:
    """True on the study database (`contracts/study_schema.sql` applied)."""
    with pool.connection() as conn:
        return (
            conn.execute("SELECT to_regclass('public.study_assignments')").fetchone()[0] is not None
        )


def assignment(conn: Any, case_id: int) -> dict[str, Any] | None:
    """The study's assignment of this (the reviewer's own) copy of a case, or None."""
    rows = _all(
        conn,
        "SELECT mode, position, practice FROM study_assignments WHERE case_id = %s",
        (case_id,),
    )
    return rows[0] if rows else None


_SUBJECT = "COALESCE(e.evidence -> 'alias_map' -> 'accounts' ->> c.subject_key, c.subject_key)"


def list_cases(
    pool: Any,
    ident: Any,
    *,
    study: bool,
    status: str | None,
    bank: str | None,
    sort: str,
    limit: int,
    cursor: str | None,
) -> models.CaseList:
    offset = int(cursor) if cursor else 0
    where, params = ["TRUE"], []
    if status:
        where.append("c.status = %s")
        params.append(status)
    if bank:
        where.append("c.bank_id = %s")
        params.append(bank)
    join = "JOIN study_assignments sa ON sa.case_id = c.case_id" if study else ""
    study_cols = (
        "sa.mode, sa.position, sa.practice,"
        if study
        else "NULL AS mode, NULL AS position, NULL AS practice,"
    )
    order = {
        "max_score": "c.max_score DESC, c.case_id",
        "age": "c.created_at, c.case_id",
        "case_id": "c.case_id",
    }[sort]
    if study:  # a reviewer works through their cases in the assigned order
        order = "sa.position"
    sql = (
        f"SELECT c.case_id, c.bank_id, {_SUBJECT} AS subject, c.case_day, c.status, c.max_score, "
        f"(SELECT count(*) FROM alerts a WHERE a.case_id = c.case_id)::int AS n_alerts, "
        f"c.created_at, {study_cols} 0 AS _pad "
        f"FROM cases c LEFT JOIN case_evidence e ON e.case_id = c.case_id {join} "
        f"WHERE {' AND '.join(where)} ORDER BY {order} LIMIT %s OFFSET %s"
    )
    with db.tenant_tx(pool, ident.bank, ident.role, ident.reviewer) as conn:
        rows = _all(conn, sql, (*params, limit + 1, offset))
    page = rows[:limit]
    for r in page:
        r.pop("_pad")
    more = len(rows) > limit
    return models.CaseList(
        cases=[models.CaseRow(**r) for r in page],
        next_cursor=str(offset + limit) if more else None,
    )


def case_detail(
    pool: Any, ident: Any, case_id: int, *, requested_mode: str, study: bool
) -> models.CaseDetail | None:
    with db.tenant_tx(pool, ident.bank, ident.role, ident.reviewer) as conn:
        cases = _all(
            conn,
            "SELECT c.case_id, c.bank_id, c.subject_key, c.case_day, c.status, c.max_score, "
            "c.created_at, e.evidence, e.as_of_ts_ms FROM cases c "
            "LEFT JOIN case_evidence e ON e.case_id = c.case_id WHERE c.case_id = %s",
            (case_id,),
        )
        if not cases:
            return None
        case = cases[0]
        assigned = assignment(conn, case_id) if study else None
        if study and assigned is None:
            return None  # a copy this reviewer was not assigned does not exist for them
        mode = assigned["mode"] if assigned else requested_mode
        assisted = mode == "assisted"
        doc = case["evidence"] or {}
        alias = (doc.get("alias_map") or {}).get("accounts", {})

        def name(key: str) -> str:
            return alias.get(key, key)

        alerts = [
            models.AlertOut(
                tx_id=a["tx_id"],
                event_ts_ms=a["event_ts_ms"],
                sender=name(a["sender_key"]),
                receiver=name(a["receiver_key"]),
                amount_usd_cents=a["amount_paid_usd_cents"],
                score=a["score"],
                threshold=a["threshold"],
                threshold_version=a["threshold_version"],
                model_version=a["model_version"],
                feature_values=a["feature_values"] if assisted else None,
                top_contribs=a["top_contribs"] if assisted else None,
            )
            for a in _all(
                conn,
                "SELECT tx_id, event_ts_ms, sender_key, receiver_key, amount_paid_usd_cents, "
                "score, threshold, threshold_version, model_version, feature_values, top_contribs "
                "FROM alerts WHERE case_id = %s ORDER BY tx_id",
                (case_id,),
            )
        ]
        evidence = None
        if doc:
            evidence = models.EvidenceOut(
                as_of_ts_ms=case["as_of_ts_ms"],
                truncated=bool(doc.get("truncated", False)),
                total_edges=doc.get("total_edges"),
                edges=[models.EdgeOut(**e) for e in doc.get("edges", [])],
                nodes=[models.NodeOut(**n) for n in doc.get("nodes", [])] if assisted else None,
            )
        draft = None
        if assisted:
            rows = _all(
                conn,
                "SELECT draft_id, model, prompt_version, created_at, validator_status, "
                "validator_errors, draft FROM case_drafts WHERE case_id = %s AND draft IS NOT NULL "
                "ORDER BY (validator_status = 'pass') DESC, draft_id DESC LIMIT 1",
                (case_id,),
            )
            if rows:
                d = rows[0]
                body = d["draft"]
                draft = models.DraftOut(
                    draft_id=d["draft_id"],
                    model=d["model"],
                    prompt_version=d["prompt_version"],
                    created_at=d["created_at"],
                    validator_status=d["validator_status"],
                    validator_errors=d["validator_errors"],
                    narrative=narrative_text(body),
                    summary=body["summary"],
                    pattern_type=body["pattern_type"],
                    pattern_rationale=body["pattern_rationale"],
                    findings=[models.FindingOut(**f) for f in body["findings"]],
                    open_questions=body["open_questions"],
                    evidence_limitations=body["evidence_limitations"],
                )
        audit = _all(
            conn,
            "SELECT at, actor, action, payload FROM audit_log WHERE case_id = %s "
            "ORDER BY at, audit_id",
            (case_id,),
        )
        if not assisted:  # a baseline reviewer is not shown that a draft or a model call exists
            audit = [
                {**a, "payload": {}}
                for a in audit
                if "draft" not in a["action"] and a["actor"] != "system:agent"
            ]
        return models.CaseDetail(
            case_id=case["case_id"],
            bank_id=case["bank_id"],
            subject=name(case["subject_key"]),
            case_day=case["case_day"],
            status=case["status"],
            max_score=case["max_score"],
            created_at=case["created_at"],
            ui_mode=mode,
            mode_forced=assigned is not None,
            practice=assigned["practice"] if assigned else None,
            position=assigned["position"] if assigned else None,
            alerts=alerts,
            evidence=evidence,
            draft=draft,
            audit=[models.AuditOut(**a) for a in audit],
            decided=case["status"] == "decided",
        )


def passed_draft(pool: Any, ident: Any, case_id: int) -> tuple[int, str] | None:
    """(draft_id, narrative text) of the draft the reviewer was shown: the validator-passed one."""
    with db.tenant_tx(pool, ident.bank, ident.role, ident.reviewer) as conn:
        rows = _all(
            conn,
            "SELECT draft_id, draft FROM case_drafts WHERE case_id = %s AND draft IS NOT NULL "
            "AND validator_status = 'pass' ORDER BY draft_id DESC LIMIT 1",
            (case_id,),
        )
    return (rows[0]["draft_id"], narrative_text(rows[0]["draft"])) if rows else None


def study_event_at(pool: Any, ident: Any, case_id: int, event: str) -> tuple[str, datetime] | None:
    with db.tenant_tx(pool, ident.bank, ident.role, ident.reviewer) as conn:
        rows = _all(
            conn,
            "SELECT ui_mode, at FROM study_events WHERE case_id = %s AND reviewer = %s "
            "AND event = %s ORDER BY at DESC LIMIT 1",
            (case_id, ident.reviewer, event),
        )
    return (rows[0]["ui_mode"], rows[0]["at"]) if rows else None


def insert_likert(pool: Any, ident: Any, body: models.LikertIn) -> None:
    with db.tenant_tx(pool, ident.bank, ident.role, ident.reviewer) as conn:
        conn.execute(
            "INSERT INTO study_likert "
            "(bank_id, reviewer, trusted_summary, graph_helped, would_use) "
            "VALUES (%s, %s, %s, %s, %s)",
            (ident.bank, ident.reviewer, body.trusted_summary, body.graph_helped, body.would_use),
        )


def today() -> date:  # pragma: no cover - trivial, kept for tests to patch
    return date.today()
