"""The review API (M07 §1): queue, case, decision, study events. `make api`.

Identity is a typed name (no authentication; the README lists it as a limitation): `X-Reviewer` is
required, `X-Bank` names the tenant (default `AML_API_DEFAULT_BANK`, else the reviewer's own name
on the study database), `X-Role` is `analyst` or `supervisor`. All data access is `aml_api` through
`db.tenant_tx`, so Postgres decides which rows exist for a request.

On the study database (`contracts/study_schema.sql`) the tenant IS the reviewer, and an assignment
decides the mode a case is shown in: `?mode=` is a request, the assignment is the answer.
"""

from __future__ import annotations

import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
)
from psycopg import errors

from services.api import models, store
from services.common import db, decisions

DEFAULT_BANK = os.environ.get("AML_API_DEFAULT_BANK", "A")
MAX_NAME = 64


@dataclass(frozen=True)
class Identity:
    reviewer: str
    bank: str
    role: str


def create_app(pool: Any | None = None, *, dbname: str | None = None) -> FastAPI:
    """`pool`: an `aml_api` pool (tests pass one); else one for `dbname` / `AML_API_DB`."""
    registry = CollectorRegistry()
    requests_total = Counter(
        "api_requests_total", "requests", ["route", "method", "code"], registry=registry
    )
    latency = Histogram("api_request_seconds", "request time", ["route"], registry=registry)
    app = FastAPI(title="stream-aml review API", version="1.0")
    state: dict[str, Any] = {}

    def get_pool() -> Any:
        if "pool" not in state:
            state["pool"] = pool or db.api_pool(dbname=dbname or os.environ.get("AML_API_DB"))
            state["study"] = store.has_study_overlay(state["pool"])
        return state["pool"]

    def study() -> bool:
        get_pool()
        return bool(state["study"])

    def identity(reviewer: str | None, bank: str | None, role: str | None) -> Identity:
        name = (reviewer or "").strip()
        if not name or len(name) > MAX_NAME:
            raise HTTPException(400, "X-Reviewer is required (a name of 1 to 64 characters)")
        tenant = name if study() else (bank or "").strip() or DEFAULT_BANK
        r = (role or "analyst").strip()
        if r not in db.ROLES:
            raise HTTPException(400, f"X-Role must be one of {db.ROLES}")
        return Identity(name, tenant, r)

    @app.middleware("http")
    async def metrics(request: Request, call_next: Callable) -> Response:
        started = time.perf_counter()
        response = await call_next(request)
        route = request.scope.get("route")
        path = getattr(route, "path", "unmatched")
        latency.labels(path).observe(time.perf_counter() - started)
        requests_total.labels(path, request.method, str(response.status_code)).inc()
        return response

    @app.get("/healthz")
    def healthz() -> dict[str, Any]:
        with get_pool().connection() as conn:
            conn.execute("SELECT 1")
        return {"ok": True, "study": study()}

    @app.get("/metrics")
    def prometheus() -> Response:
        return Response(generate_latest(registry), media_type=CONTENT_TYPE_LATEST)

    @app.get("/cases", response_model=models.CaseList)
    def list_cases(
        status: str | None = None,
        bank: str | None = None,
        sort: str = Query("max_score", pattern="^(max_score|age|case_id)$"),
        limit: int = Query(50, ge=1, le=200),
        cursor: str | None = Query(None, pattern=r"^\d{1,9}$"),
        x_reviewer: str | None = Header(None),
        x_bank: str | None = Header(None),
        x_role: str | None = Header(None),
    ) -> models.CaseList:
        ident = identity(x_reviewer, x_bank, x_role)
        return store.list_cases(
            get_pool(), ident, study=study(), status=status, bank=bank, sort=sort, limit=limit,
            cursor=cursor,
        )  # fmt: skip

    @app.get("/cases/{case_id}", response_model=models.CaseDetail)
    def get_case(
        case_id: int,
        mode: models.Mode = "assisted",
        x_reviewer: str | None = Header(None),
        x_bank: str | None = Header(None),
        x_role: str | None = Header(None),
    ) -> models.CaseDetail:
        ident = identity(x_reviewer, x_bank, x_role)
        found = store.case_detail(get_pool(), ident, case_id, requested_mode=mode, study=study())
        if found is None:
            raise HTTPException(404, f"case {case_id} does not exist for this reviewer")
        return found

    @app.post("/cases/{case_id}/decision", response_model=models.DecisionOut)
    def decide(
        case_id: int,
        body: models.DecisionIn,
        x_reviewer: str | None = Header(None),
        x_bank: str | None = Header(None),
        x_role: str | None = Header(None),
    ) -> models.DecisionOut:
        ident = identity(x_reviewer, x_bank, x_role)
        if body.reviewer is not None and body.reviewer.strip() != ident.reviewer:
            raise HTTPException(422, "body.reviewer differs from the X-Reviewer header")
        if body.reason_code not in models.REASON_CODES[body.decision]:
            raise HTTPException(
                422,
                f"reason_code for {body.decision}: one of {models.REASON_CODES[body.decision]}",
            )
        pool_ = get_pool()
        detail = store.case_detail(
            pool_, ident, case_id, requested_mode=body.ui_mode or "assisted", study=study()
        )
        if detail is None:
            raise HTTPException(404, f"case {case_id} does not exist for this reviewer")
        mode = detail.ui_mode
        draft_id: int | None = None
        ratio: float | None = None
        edited = body.edited_narrative
        if mode == "assisted":  # in baseline the reviewer never saw a draft, so none is cited
            shown = store.passed_draft(pool_, ident, case_id)
            if shown is not None:
                draft_id = shown[0]
                ratio = 0.0 if edited is None else store.edit_distance_ratio(shown[1], edited)
        elif edited is not None:
            raise HTTPException(422, "there is no draft to edit in baseline mode")
        try:
            got = decisions.record_decision(
                pool_, bank_id=ident.bank, role=ident.role, reviewer=ident.reviewer,
                case_id=case_id, decision=body.decision, reason_code=body.reason_code,
                draft_id=draft_id, ui_mode=mode, edited_narrative=edited,
                edit_distance_ratio=ratio, study_event=study(),
            )  # fmt: skip
        except decisions.CaseNotFound as exc:
            raise HTTPException(404, str(exc)) from exc
        except decisions.AlreadyDecided as exc:
            raise HTTPException(409, str(exc)) from exc
        except decisions.NoViewStart as exc:
            raise HTTPException(409, f"{exc}: open the case first (view_start)") from exc
        except decisions.DraftNotShowable as exc:
            raise HTTPException(422, str(exc)) from exc
        except errors.CheckViolation as exc:
            raise HTTPException(422, "the database refused that decision or reason code") from exc
        return models.DecisionOut(
            decision_id=got.decision_id, case_id=case_id, decided_at=got.decided_at,
            view_started_at=got.view_started_at, ui_mode=mode, edit_distance_ratio=ratio,
        )  # fmt: skip

    @app.post("/study/events", response_model=models.StudyEventOut)
    def study_event(
        body: models.StudyEventIn,
        x_reviewer: str | None = Header(None),
        x_bank: str | None = Header(None),
        x_role: str | None = Header(None),
    ) -> models.StudyEventOut:
        ident = identity(x_reviewer, x_bank, x_role)
        if body.reviewer.strip() != ident.reviewer:
            raise HTTPException(422, "body.reviewer differs from the X-Reviewer header")
        pool_ = get_pool()
        detail = store.case_detail(
            pool_, ident, body.case_id, requested_mode=body.ui_mode or "assisted", study=study()
        )
        if detail is None:
            raise HTTPException(404, f"case {body.case_id} does not exist for this reviewer")
        if body.event == "view_start":
            try:
                at = decisions.record_view_start(
                    pool_, bank_id=ident.bank, role=ident.role, reviewer=ident.reviewer,
                    case_id=body.case_id, ui_mode=detail.ui_mode,
                )  # fmt: skip
            except decisions.CaseNotFound as exc:
                raise HTTPException(404, str(exc)) from exc
        else:
            # the decision event is written with the decision, by the server, in one transaction
            found = store.study_event_at(pool_, ident, body.case_id, "decision")
            if found is None:
                raise HTTPException(409, "a decision event exists only once the case is decided")
            at = found[1]
        return models.StudyEventOut(
            case_id=body.case_id, reviewer=ident.reviewer, ui_mode=detail.ui_mode,
            event=body.event, at=at,
        )  # fmt: skip

    @app.post("/study/likert", status_code=201)
    def likert(
        body: models.LikertIn,
        x_reviewer: str | None = Header(None),
        x_bank: str | None = Header(None),
        x_role: str | None = Header(None),
    ) -> dict[str, bool]:
        ident = identity(x_reviewer, x_bank, x_role)
        if not study():
            raise HTTPException(404, "this is not the study database")
        try:
            store.insert_likert(get_pool(), ident, body)
        except errors.UniqueViolation as exc:
            raise HTTPException(409, "the Likert answers are given once per reviewer") from exc
        return {"ok": True}

    return app
