"""The review API on a throwaway database (M10 B1; needs `make up`).

What is shown: tenant isolation through the API (an A analyst sees none of B's or C's cases), what
`baseline` withholds ON THE SERVER, the decision rules (409 on a second, view_start first, edit
distance), the study overlay (the assignment decides the mode, a reviewer sees only their copies,
`aml_api` cannot read ground truth).
"""

from collections.abc import Iterator
from datetime import date
from typing import Any

import psycopg
import pytest
from psycopg import errors
from psycopg.types.json import Jsonb
from starlette.testclient import TestClient

from services.api.app import create_app
from services.api.models import REASON_CODES
from services.api.store import edit_distance_ratio, narrative_text
from services.common import db
from tests.integration.test_contracts_db import _apply, _connect, throwaway_db  # noqa: F401

pytestmark = pytest.mark.integration

DAY = date(2022, 9, 9)
DRAFT = {
    "summary": "Money went out to many accounts quickly.",
    "pattern_type": "FAN_OUT",
    "pattern_rationale": "One sender, many receivers within hours.",
    "findings": [
        {"statement": "Fan out.", "tx_ids": [1], "accounts": ["ACCT-2"], "amounts_usd": []}
    ],
    "open_questions": ["Who owns ACCT-2?"],
    "evidence_limitations": "72 h window.",
}
TOP = [{"feature": "out_degree_24h", "value": 9.0, "contribution": 0.7}]
EVIDENCE = {
    "nodes": [
        {"account": "ACCT-1", "bank": "BANK-1", "hop": 0, "profile": {"x": 1}},
        {"account": "ACCT-2", "bank": "BANK-1", "hop": 1, "profile": None},
    ],
    "edges": [
        {"tx_id": 1, "event_ts_ms": 1, "sender": "ACCT-1", "receiver": "ACCT-2",
         "amount_usd_cents": 1000, "payment_currency": "USD", "receiving_currency": "USD",
         "payment_format": "ACH", "alerted": True},
    ],
    "truncated": False,
    "total_edges": 1,
    "alias_map": {"accounts": {"A:s": "ACCT-1", "A:r": "ACCT-2"}, "banks": {"10": "BANK-1"}},
}  # fmt: skip


def seed_case(conn: psycopg.Connection, bank: str, tx_id: int, *, draft: bool = True) -> int:
    case = conn.execute(
        "INSERT INTO cases (bank_id, subject_key, case_day, status, max_score) "
        "VALUES (%s, 'A:s', %s, 'ready', 0.9) RETURNING case_id",
        (bank, DAY),
    ).fetchone()[0]
    conn.execute(
        "INSERT INTO alerts (tx_id, case_id, bank_id, sender_key, receiver_key, event_ts_ms, "
        "amount_paid_usd_cents, score, threshold, threshold_version, model_name, model_version, "
        "spec_version, feature_values, top_contribs, connector_ts_ms, features_ts_ms, "
        "scored_ts_ms, alert_ts_ms) VALUES (%s, %s, %s, 'A:s', 'A:r', 1, 1000, 0.9, 0.5, 't', "
        "'aml-xgb', '3', 1, %s, %s, 1, 1, 1, 1)",
        (tx_id, case, bank, Jsonb({"out_degree_24h": 9}), Jsonb(TOP)),
    )
    conn.execute(
        "INSERT INTO case_evidence (case_id, as_of_tx_id, as_of_ts_ms, evidence) "
        "VALUES (%s, %s, 1, %s)",
        (case, tx_id, Jsonb(EVIDENCE)),
    )
    if draft:
        conn.execute(
            "INSERT INTO case_drafts (case_id, attempt, model, prompt_version, draft, "
            "validator_status) VALUES (%s, 1, 'm', 'v1', %s, 'pass')",
            (case, Jsonb(DRAFT)),
        )
        conn.execute(
            "INSERT INTO audit_log (case_id, bank_id, actor, action) "
            "VALUES (%s, %s, 'system:agent', 'draft_created')",
            (case, bank),
        )
    conn.execute(
        "INSERT INTO audit_log (case_id, bank_id, actor, action) "
        "VALUES (%s, %s, 'system:alerts', 'alert_attached')",
        (case, bank),
    )
    return case


@pytest.fixture()
def api(throwaway_db: str) -> Iterator[dict[str, Any]]:  # noqa: F811
    _apply(throwaway_db, "postgres_schema.sql")
    out: dict[str, Any] = {"db": throwaway_db}
    with _connect(throwaway_db) as conn:
        for i, bank in enumerate("ABC"):
            out[bank] = seed_case(conn, bank, 100 + i)
    pool = db.api_pool(dbname=throwaway_db, max_size=4)
    out["pool"] = pool
    out["client"] = TestClient(create_app(pool))
    try:
        yield out
    finally:
        pool.close()


def hdr(reviewer: str = "ann", bank: str = "A") -> dict[str, str]:
    return {"X-Reviewer": reviewer, "X-Bank": bank}


def test_an_a_analyst_sees_none_of_b_or_c(api: dict[str, Any]) -> None:
    c = api["client"]
    mine = c.get("/cases", headers=hdr()).json()["cases"]
    assert [r["case_id"] for r in mine] == [api["A"]] and mine[0]["subject"] == "ACCT-1"
    for other in ("B", "C"):
        assert c.get(f"/cases/{api[other]}", headers=hdr()).status_code == 404
        assert c.get("/cases", params={"bank": other}, headers=hdr()).json()["cases"] == []
        got = c.post(
            f"/cases/{api[other]}/decision",
            json={"decision": "dismiss", "reason_code": "other_benign"},
            headers=hdr(),
        )
        assert got.status_code == 404
    assert [r["case_id"] for r in c.get("/cases", headers=hdr(bank="C")).json()["cases"]] == [
        api["C"]
    ]


def test_a_reviewer_name_is_required_and_a_role_is_checked(api: dict[str, Any]) -> None:
    c = api["client"]
    assert c.get("/cases").status_code == 400
    assert c.get("/cases", headers={**hdr(), "X-Role": "root"}).status_code == 400
    assert c.get("/healthz").json() == {"ok": True, "study": False}
    assert b"api_requests_total" in c.get("/metrics").content


def test_baseline_withholds_the_draft_the_graph_and_the_shap_on_the_server(
    api: dict[str, Any],
) -> None:
    c = api["client"]
    raw = c.get(f"/cases/{api['A']}", params={"mode": "baseline"}, headers=hdr())
    got = raw.json()
    assert got["ui_mode"] == "baseline"
    assert got["draft"] is None
    assert got["evidence"]["nodes"] is None and len(got["evidence"]["edges"]) == 1
    assert got["alerts"][0]["top_contribs"] is None and got["alerts"][0]["feature_values"] is None
    assert got["alerts"][0]["score"] == 0.9  # alert info stays
    assert {a["action"] for a in got["audit"]} == {"alert_attached"}  # no trace of a draft
    for needle in (
        DRAFT["summary"],
        "out_degree_24h",
        "ACCT-2's profile",
        "validator_status",
        "FAN_OUT",
    ):
        assert needle not in raw.text, needle
    assisted = c.get(f"/cases/{api['A']}", params={"mode": "assisted"}, headers=hdr()).json()
    assert assisted["draft"]["narrative"] == narrative_text(DRAFT)
    assert assisted["draft"]["pattern_type"] == "FAN_OUT"
    assert len(assisted["evidence"]["nodes"]) == 2
    assert assisted["alerts"][0]["top_contribs"] == TOP


def test_a_decision_needs_a_view_start_is_once_only_and_measures_the_edit(
    api: dict[str, Any],
) -> None:
    c, case = api["client"], api["A"]
    body = {"decision": "escalate", "reason_code": "layering_pattern"}
    assert c.post(f"/cases/{case}/decision", json=body, headers=hdr()).status_code == 409
    started = c.post(
        "/study/events",
        json={"case_id": case, "reviewer": "ann", "event": "view_start"},
        headers=hdr(),
    )
    assert started.status_code == 200 and started.json()["ui_mode"] == "assisted"
    original = narrative_text(DRAFT)
    edited = original + " Reviewed."
    ok = c.post(
        f"/cases/{case}/decision",
        json={**body, "edited_narrative": edited, "view_started_at": "1999-01-01T00:00:00Z"},
        headers=hdr(),
    )
    assert ok.status_code == 200, ok.text
    got = ok.json()
    assert got["edit_distance_ratio"] == pytest.approx(edit_distance_ratio(original, edited))
    assert 0 < got["edit_distance_ratio"] < 0.2
    assert got["view_started_at"] > "2000"  # the client's time is ignored: the server's view_start
    assert c.post(f"/cases/{case}/decision", json=body, headers=hdr()).status_code == 409
    with _connect(api["db"]) as conn:
        draft_id, narrative, ratio, n_audit = conn.execute(
            "SELECT d.draft_id, d.edited_narrative, d.edit_distance_ratio, "
            "(SELECT count(*) FROM audit_log WHERE action = 'decision_made') FROM decisions d"
        ).fetchone()
    assert (
        draft_id is not None
        and narrative == edited
        and ratio == pytest.approx(got["edit_distance_ratio"])
    )
    assert n_audit == 1
    assert c.get(f"/cases/{case}", headers=hdr()).json()["decided"] is True


def test_no_edit_is_ratio_zero_baseline_cites_no_draft_and_codes_are_checked(
    api: dict[str, Any],
) -> None:
    c = api["client"]
    case = api["A"]
    bad = c.post(
        f"/cases/{case}/decision",
        json={"decision": "escalate", "reason_code": "legitimate_activity"},
        headers=hdr(),
    )
    assert bad.status_code == 422  # a dismiss code on an escalate
    c.post("/study/events", json={"case_id": case, "reviewer": "bo", "event": "view_start",
                                  "ui_mode": "baseline"}, headers=hdr("bo"))  # fmt: skip
    edit_in_baseline = c.post(
        f"/cases/{case}/decision",
        json={"decision": "dismiss", "reason_code": "other_benign", "ui_mode": "baseline",
              "edited_narrative": "x"},
        headers=hdr("bo"),
    )  # fmt: skip
    assert edit_in_baseline.status_code == 422
    ok = c.post(
        f"/cases/{case}/decision",
        json={"decision": "dismiss", "reason_code": "other_benign", "ui_mode": "baseline"},
        headers=hdr("bo"),
    )
    assert ok.status_code == 200 and ok.json()["edit_distance_ratio"] is None
    with _connect(api["db"]) as conn:
        assert conn.execute("SELECT draft_id, ui_mode FROM decisions").fetchone() == (
            None,
            "baseline",
        )
    assert set(REASON_CODES) == {"escalate", "dismiss"}


# --- the study overlay ----------------------------------------------------------------------------


@pytest.fixture()
def study(throwaway_db: str) -> Iterator[dict[str, Any]]:  # noqa: F811
    _apply(throwaway_db, "postgres_schema.sql")
    _apply(throwaway_db, "study_schema.sql")
    out: dict[str, Any] = {"db": throwaway_db}
    with _connect(throwaway_db) as conn:
        for reviewer, mode in (("R1", "baseline"), ("R2", "assisted")):
            case = seed_case(conn, reviewer, 500)  # the SAME alert id in both copies
            out[reviewer] = case
            conn.execute(
                "INSERT INTO study_assignments (bank_id, case_id, source_case_id, mode, position) "
                "VALUES (%s, %s, 77, %s, 1)",
                (reviewer, case, mode),
            )
        conn.execute(
            "INSERT INTO study_truth "
            "(source_case_id, is_laundering, pattern_type, origin_bank, pool) "
            "VALUES (77, true, 'FAN_OUT', 'A', 'study')"
        )
    pool = db.api_pool(dbname=throwaway_db, max_size=4)
    out["pool"] = pool
    out["client"] = TestClient(create_app(pool))
    try:
        yield out
    finally:
        pool.close()


def test_the_assignment_decides_the_mode_and_a_reviewer_sees_only_their_copy(
    study: dict[str, Any],
) -> None:
    c = study["client"]
    assert c.get("/healthz").json()["study"] is True
    r1 = c.get("/cases", headers={"X-Reviewer": "R1"}).json()["cases"]
    assert [(r["case_id"], r["mode"], r["position"]) for r in r1] == [(study["R1"], "baseline", 1)]
    # R1 asks for the assisted view of their baseline case: the server answers baseline
    got = c.get(f"/cases/{study['R1']}", params={"mode": "assisted"}, headers={"X-Reviewer": "R1"})
    assert got.json()["ui_mode"] == "baseline" and got.json()["mode_forced"] is True
    assert got.json()["draft"] is None and got.json()["evidence"]["nodes"] is None
    # R1 cannot open R2's copy, and naming R2's tenant in X-Bank changes nothing
    assert c.get(f"/cases/{study['R2']}", headers={"X-Reviewer": "R1"}).status_code == 404
    assert (
        c.get(f"/cases/{study['R2']}", headers={"X-Reviewer": "R1", "X-Bank": "R2"}).status_code
        == 404
    )
    assert c.get("/cases", headers={"X-Reviewer": "R9"}).json()["cases"] == []


def test_a_study_decision_writes_its_server_side_event_and_the_likert_once(
    study: dict[str, Any],
) -> None:
    c, case = study["client"], study["R2"]
    h = {"X-Reviewer": "R2"}
    assert c.post("/study/events", json={"case_id": case, "reviewer": "R2", "event": "decision"},
                  headers=h).status_code == 409  # fmt: skip
    c.post(
        "/study/events", json={"case_id": case, "reviewer": "R2", "event": "view_start"}, headers=h
    )
    body = {"decision": "escalate", "reason_code": "layering_pattern"}
    done = c.post(f"/cases/{case}/decision", json=body, headers=h)
    assert done.status_code == 200 and done.json()["edit_distance_ratio"] == 0.0
    with _connect(study["db"]) as conn:
        events = conn.execute(
            "SELECT event FROM study_events WHERE case_id = %s ORDER BY event_id", (case,)
        ).fetchall()
    assert events == [("view_start",), ("decision",)]
    posted = c.post("/study/events", json={"case_id": case, "reviewer": "R2", "event": "decision"},
                    headers=h)  # fmt: skip
    assert posted.status_code == 200
    answers = {"trusted_summary": 4, "graph_helped": 3, "would_use": 5}
    assert c.post("/study/likert", json=answers, headers=h).status_code == 201
    assert c.post("/study/likert", json=answers, headers=h).status_code == 409
    assert c.post("/study/likert", json={**answers, "would_use": 9}, headers=h).status_code == 422


def test_aml_api_cannot_read_ground_truth_in_the_study_database(study: dict[str, Any]) -> None:
    with study["pool"].connection() as conn:
        with pytest.raises(errors.InsufficientPrivilege):
            conn.execute("SELECT * FROM study_truth")
    with study["pool"].connection() as conn:
        with pytest.raises(errors.InsufficientPrivilege):
            conn.execute("SELECT is_laundering FROM study_truth")
    with study["pool"].connection() as conn:
        # a tenant's assignments are visible only to that tenant
        conn.execute("SELECT set_config('app.bank_id', 'R1', false)")
        assert conn.execute("SELECT count(*) FROM study_assignments").fetchone()[0] == 1
        conn.execute("SELECT set_config('app.bank_id', '', false)")
        assert conn.execute("SELECT count(*) FROM study_assignments").fetchone()[0] == 0
