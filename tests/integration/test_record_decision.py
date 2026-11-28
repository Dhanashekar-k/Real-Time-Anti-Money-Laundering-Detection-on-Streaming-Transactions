"""services/common/decisions.py: the decision write, as `aml_api` through `tenant_tx` (M07 §1, D72).

Needs `make up`. Each test gets a throwaway database with the contract applied.
"""

from collections.abc import Iterator
from datetime import date

import psycopg
import pytest

from batch.spark import build_training_set as bts
from services.common import db, decisions
from tests.integration.test_contracts_db import _apply, _connect, throwaway_db  # noqa: F401

pytestmark = pytest.mark.integration

DAY = date(2022, 9, 8)


@pytest.fixture()
def store(throwaway_db: str) -> Iterator[dict]:  # noqa: F811
    """Two cases of two banks, each with one alert; bank A's has a passed and a failed draft."""
    _apply(throwaway_db, "postgres_schema.sql")
    out: dict = {"db": throwaway_db}
    with _connect(throwaway_db) as conn:
        for bank, tx_id in (("A", 101), ("B", 202)):
            case = conn.execute(
                "INSERT INTO cases (bank_id, subject_key, case_day, status, max_score) "
                "VALUES (%s, %s, %s, 'ready', 0.9) RETURNING case_id",
                (bank, f"{bank}:s", DAY),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO alerts (tx_id, case_id, bank_id, sender_key, receiver_key, "
                "event_ts_ms, amount_paid_usd_cents, score, threshold, threshold_version, "
                "model_name, model_version, spec_version, feature_values, top_contribs, "
                "connector_ts_ms, features_ts_ms, scored_ts_ms, alert_ts_ms) VALUES "
                "(%s, %s, %s, %s, 'x', 1, 1, 0.9, 0.5, 't', 'aml-xgb', '3', 1, '{}', '[]', "
                "1, 1, 1, 1)",
                (tx_id, case, bank, f"{bank}:s"),
            )
            out[bank] = case
        for key, status in (("passed", "pass"), ("failed", "fail")):
            out[key] = conn.execute(
                "INSERT INTO case_drafts (case_id, attempt, model, prompt_version, "
                "validator_status) VALUES (%s, 1, 'm', 'v1', %s) RETURNING draft_id",
                (out["A"], status),
            ).fetchone()[0]
    pool = db.api_pool(dbname=throwaway_db, max_size=2)
    out["pool"] = pool
    try:
        yield out
    finally:
        pool.close()


def _who(store: dict, **over) -> dict:
    return {"bank_id": "A", "role": "analyst", "reviewer": "ann", "case_id": store["A"], **over}


def _decide(store: dict, **over) -> decisions.Recorded:
    args = {"decision": "escalate", "reason_code": "other_suspicious", "draft_id": store["passed"]}
    return decisions.record_decision(store["pool"], **_who(store), **{**args, **over})


def _counts(dbname: str) -> tuple[int, int, str]:
    with _connect(dbname) as conn:
        n = conn.execute("SELECT count(*) FROM decisions").fetchone()[0]
        audit = conn.execute(
            "SELECT count(*) FROM audit_log WHERE action = 'decision_made'"
        ).fetchone()[0]
        status = conn.execute("SELECT status FROM cases WHERE bank_id = 'A'").fetchone()[0]
    return n, audit, status


def test_the_pool_connects_as_aml_api(store: dict) -> None:
    with store["pool"].connection() as conn:
        user, bypass = conn.execute(
            "SELECT current_user, rolbypassrls FROM pg_roles WHERE rolname = current_user"
        ).fetchone()
    assert user == "aml_api" and bypass is False


def test_a_decision_its_audit_row_and_the_case_status_arrive_together(store: dict) -> None:
    viewed = decisions.record_view_start(store["pool"], **_who(store))
    got = _decide(store)
    assert _counts(store["db"]) == (1, 1, "decided")
    assert got.view_started_at == viewed <= got.decided_at
    with _connect(store["db"]) as conn:
        actor, case_id, payload = conn.execute(
            "SELECT actor, case_id, payload FROM audit_log WHERE action = 'decision_made'"
        ).fetchone()
    assert actor == "reviewer:ann" and case_id == store["A"]
    assert payload["decision_id"] == got.decision_id and payload["decision"] == "escalate"


def test_a_failed_audit_row_takes_the_decision_with_it(store: dict) -> None:
    decisions.record_view_start(store["pool"], **_who(store))
    with _connect(store["db"]) as conn:
        conn.execute(
            "CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN RAISE EXCEPTION 'audit refused'; END $$"
        )
        conn.execute(
            "CREATE TRIGGER no_audit BEFORE INSERT ON audit_log "
            "FOR EACH ROW EXECUTE FUNCTION refuse()"
        )
    with pytest.raises(psycopg.errors.RaiseException):
        _decide(store)
    assert _counts(store["db"]) == (0, 0, "ready")


def test_a_second_decision_is_refused_and_writes_nothing(store: dict) -> None:
    decisions.record_view_start(store["pool"], **_who(store))
    _decide(store)
    with pytest.raises(decisions.AlreadyDecided):
        _decide(store, decision="dismiss", reason_code="other_benign")
    assert _counts(store["db"]) == (1, 1, "decided")


def test_another_banks_case_does_not_exist_for_this_reviewer(store: dict) -> None:
    with pytest.raises(decisions.CaseNotFound):
        decisions.record_view_start(store["pool"], **_who(store, case_id=store["B"]))
    with pytest.raises(decisions.CaseNotFound):
        decisions.record_decision(
            store["pool"], **_who(store, case_id=store["B"]),
            decision="escalate", reason_code="other_suspicious", draft_id=None,
        )  # fmt: skip
    assert _counts(store["db"]) == (0, 0, "ready")


def test_a_decision_needs_the_reviewers_own_view_start(store: dict) -> None:
    decisions.record_view_start(store["pool"], **_who(store, reviewer="bob"))
    with pytest.raises(decisions.NoViewStart):
        _decide(store)
    assert _counts(store["db"]) == (0, 0, "ready")


def test_only_a_validator_passed_draft_of_the_case_can_be_cited(store: dict) -> None:
    decisions.record_view_start(store["pool"], **_who(store))
    for draft_id in (store["failed"], 999_999):
        with pytest.raises(decisions.DraftNotShowable):
            _decide(store, draft_id=draft_id)
    assert _counts(store["db"]) == (0, 0, "ready")


def test_a_reason_code_of_the_other_decision_is_refused(store: dict) -> None:
    decisions.record_view_start(store["pool"], **_who(store))
    with pytest.raises(psycopg.errors.CheckViolation):
        _decide(store, reason_code="other_benign")
    assert _counts(store["db"]) == (0, 0, "ready")


def test_the_decision_covers_the_alerts_that_existed_when_viewed(store: dict) -> None:
    """The row the next training set picks up: the case's alert, with the decision."""
    decisions.record_view_start(store["pool"], **_who(store))
    _decide(store)
    with _connect(store["db"]) as conn:
        covered = bts.load_decisions(conn, as_of=DAY)
    assert covered[["tx_id", "decision"]].values.tolist() == [[101, "escalate"]]
