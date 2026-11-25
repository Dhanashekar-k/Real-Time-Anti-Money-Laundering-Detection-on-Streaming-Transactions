"""M06: what the agent writes to Postgres: `case_drafts` rows (with the raw stop_reason, contract
2.2), the alert summaries it reads, and the case status. Scratch database of conftest.
"""

from __future__ import annotations

import json
import os
from decimal import Decimal
from pathlib import Path

import psycopg
import pytest
from psycopg.types.json import Jsonb

from services.agent import client, drafts
from services.agent.models import CaseDraft

pytestmark = pytest.mark.integration

ROOT = Path(__file__).resolve().parents[2]
ADMIN_PW = os.environ.get("AML_PG_PASSWORD", "postgres")  # local-dev default of the compose file


def admin(dbname: str) -> psycopg.Connection:
    return psycopg.connect(
        host="localhost", port=5432, dbname=dbname, user="postgres", password=ADMIN_PW,
        autocommit=True,
    )  # fmt: skip


def seed_case(conn, tx_id=7, score=0.91, contribs=None) -> int:
    case_id = conn.execute(
        "INSERT INTO cases (bank_id, subject_key, case_day, max_score) "
        "VALUES ('A', %s, DATE '2022-09-08', %s) RETURNING case_id",
        (f"0210:S{tx_id}", score),
    ).fetchone()[0]
    conn.execute(
        "INSERT INTO alerts (tx_id, case_id, bank_id, sender_key, receiver_key, event_ts_ms, "
        "amount_paid_usd_cents, score, threshold, threshold_version, model_name, model_version, "
        "spec_version, feature_values, top_contribs, connector_ts_ms, features_ts_ms, "
        "scored_ts_ms, alert_ts_ms) VALUES (%s, %s, 'A', %s, '0220:R1', 1662598800000, 100, %s, "
        "0.5, 'v', 'aml-xgb', '3', 1, '{}'::jsonb, %s, 1, 1, 1, 1)",
        (
            tx_id, case_id, f"0210:S{tx_id}", score,
            Jsonb(contribs or [{"feature": "s_out_count_24h", "value": 3.0, "contribution": 0.3}]),
        ),
    )  # fmt: skip
    return case_id


def one_attempt(status="pass", stop="end_turn", errors=None) -> client.Attempt:
    draft = CaseDraft(
        summary="No typology is evident.", pattern_type="NONE_EVIDENT",
        pattern_rationale="No structure.", findings=[], open_questions=[], evidence_limitations="-",
    )  # fmt: skip
    return client.Attempt(
        attempt=1, model="claude-haiku-5-5", status=status,
        draft=draft if status != "error" else None, raw_text="{}", errors=errors or [],
        stop_reason=stop, input_tokens=1200, output_tokens=340, cache_read_tokens=900,
        cache_creation_tokens=0, latency_ms=812, cost_usd=Decimal("0.000123"), request_id="req_1",
    )  # fmt: skip


def test_case_drafts_has_a_stop_reason_column_and_the_schema_file_migrates_an_older_database(
    scratch_db,
):
    def has_column(conn):
        return conn.execute(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE table_name = 'case_drafts' AND column_name = 'stop_reason'"
        ).fetchone()[0]

    with admin(scratch_db) as conn:
        assert has_column(conn) == 1
        conn.execute("ALTER TABLE case_drafts DROP COLUMN stop_reason")
        assert has_column(conn) == 0  # a 2.1 database
        conn.execute((ROOT / "contracts" / "postgres_schema.sql").read_text())
        assert has_column(conn) == 1  # the file migrates it, and re-applying is harmless
        conn.execute((ROOT / "contracts" / "postgres_schema.sql").read_text())


def test_store_attempts_writes_one_row_per_attempt_with_tokens_cost_and_stop_reason(svc_pool):
    with svc_pool.connection() as conn:
        case_id = seed_case(conn)
        drafts.store_attempts(conn, case_id, "v1", [one_attempt("pass")])
        row = conn.execute(
            "SELECT attempt, model, prompt_version, validator_status, validator_errors, "
            "input_tokens, output_tokens, cache_read_tokens, latency_ms, cost_usd, stop_reason, "
            "draft->>'pattern_type' FROM case_drafts WHERE case_id = %s",
            (case_id,),
        ).fetchone()
    assert row == (1, "claude-haiku-5-5", "v1", "pass", [], 1200, 340, 900, 812,
                   Decimal("0.000123"), "end_turn", "NONE_EVIDENT")  # fmt: skip


def test_an_error_attempt_keeps_its_stop_reason_and_a_null_draft(svc_pool):
    err = [
        {"rule": None, "code": "stop_reason_refusal", "message": "the model stopped with refusal"}
    ]
    with svc_pool.connection() as conn:
        case_id = seed_case(conn)
        drafts.store_attempts(conn, case_id, "v1", [one_attempt("error", "refusal", err)])
        row = conn.execute(
            "SELECT validator_status, stop_reason, draft, validator_errors FROM case_drafts"
        ).fetchone()
    assert row[0] == "error" and row[1] == "refusal" and row[2] is None
    assert json.loads(json.dumps(row[3])) == err


def test_alert_summaries_come_back_with_score_and_top_contributions(svc_pool):
    with svc_pool.connection() as conn:
        case_id = seed_case(conn, tx_id=11, score=0.88)
        alerts, total = drafts.load_alert_summaries(conn, case_id)
    assert total == 1 and alerts[0].tx_id == 11 and alerts[0].score == pytest.approx(0.88)
    assert alerts[0].top_contribs[0]["feature"] == "s_out_count_24h"


def test_the_agent_writes_the_case_status_and_an_audit_row(svc_pool):
    with svc_pool.connection() as conn:
        case_id = seed_case(conn)
        drafts.finish_case(conn, case_id, "ready", {"draft_attempts": 1})
        status = conn.execute("SELECT status FROM cases WHERE case_id = %s", (case_id,)).fetchone()[
            0
        ]
        actor, action = conn.execute(
            "SELECT actor, action FROM audit_log WHERE case_id = %s", (case_id,)
        ).fetchone()
    assert status == "ready" and (actor, action) == ("system:agent", "draft_created")


def test_a_needs_review_case_is_recorded_as_such(svc_pool):
    with svc_pool.connection() as conn:
        case_id = seed_case(conn)
        drafts.finish_case(conn, case_id, "needs_review", {"draft_attempts": 2})
        status, action = conn.execute(
            "SELECT c.status, a.action FROM cases c JOIN audit_log a USING (case_id)"
        ).fetchone()
    assert (status, action) == ("needs_review", "draft_needs_review")


def test_finish_case_refuses_a_status_the_agent_does_not_set(svc_pool):
    with svc_pool.connection() as conn:
        case_id = seed_case(conn)
        with pytest.raises(ValueError):
            drafts.finish_case(conn, case_id, "decided", {})
