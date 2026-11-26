"""Which alerts a decision labels, against a real Postgres (D70). Needs `make up`."""

from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta

import psycopg
import pytest

from batch.spark import build_training_set as bts
from tests.integration.test_contracts_db import _apply, _connect, throwaway_db  # noqa: F401

pytestmark = pytest.mark.integration

T0 = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)  # wall clock of the review session
DAY_MS = 86_400_000
SEP9 = int(datetime(2022, 9, 9, tzinfo=UTC).timestamp() * 1000)


@pytest.fixture
def db(throwaway_db: str) -> Iterator[psycopg.Connection]:  # noqa: F811
    _apply(throwaway_db, "postgres_schema.sql")
    with _connect(throwaway_db) as conn:
        yield conn


def _case(conn: psycopg.Connection, subject: str, day: str) -> int:
    return conn.execute(
        "INSERT INTO cases (bank_id, subject_key, case_day, max_score) "
        "VALUES ('A', %s, %s, 0.9) RETURNING case_id",
        (subject, day),
    ).fetchone()[0]


def _alert(conn, case_id: int, tx_id: int, ts_ms: int, created: datetime) -> None:
    conn.execute(
        "INSERT INTO alerts (tx_id, case_id, bank_id, sender_key, receiver_key, event_ts_ms, "
        "amount_paid_usd_cents, score, threshold, threshold_version, model_name, model_version, "
        "spec_version, feature_values, top_contribs, connector_ts_ms, features_ts_ms, "
        "scored_ts_ms, alert_ts_ms, created_at) VALUES (%s, %s, 'A', 's', 'r', %s, 1, 0.9, 0.3, "
        "'t', 'aml-xgb', '3', 1, '{}', '[]', 0, 0, 0, 0, %s)",
        (tx_id, case_id, ts_ms, created),
    )


def _decide(conn, case_id: int, decision: str, decided: datetime, viewed=None) -> None:
    reason = "other_suspicious" if decision == "escalate" else "other_benign"
    conn.execute(
        "INSERT INTO decisions (case_id, reviewer, decision, reason_code, view_started_at, "
        "decided_at) VALUES (%s, 'ann', %s, %s, %s, %s)",
        (case_id, decision, reason, viewed, decided),
    )


def test_a_decision_covers_only_the_alerts_that_existed_when_the_review_started(db) -> None:
    case = _case(db, "a1", "2022-09-09")
    minute = timedelta(minutes=1)
    _alert(db, case, 1, SEP9 + 1000, T0 - 5 * minute)  # seen
    _alert(db, case, 2, SEP9 + 2000, T0 + 1 * minute)  # arrived while the page was open
    _alert(db, case, 3, SEP9 + 3000, T0 + 9 * minute)  # arrived after the decision
    _decide(db, case, "escalate", decided=T0 + 3 * minute, viewed=T0)
    got = bts.load_decisions(db, as_of=date(2022, 9, 9))
    assert got[["tx_id", "decision"]].values.tolist() == [[1, "escalate"]]


def test_without_a_view_time_the_decision_time_is_the_limit(db) -> None:
    case = _case(db, "a1", "2022-09-09")
    _alert(db, case, 1, SEP9 + 1000, T0 - timedelta(minutes=1))
    _alert(db, case, 2, SEP9 + 2000, T0 + timedelta(minutes=1))
    _decide(db, case, "dismiss", decided=T0)
    assert bts.load_decisions(db, as_of=date(2022, 9, 9))["tx_id"].tolist() == [1]


def test_a_view_time_after_the_decision_cannot_widen_the_coverage(db) -> None:
    case = _case(db, "a1", "2022-09-09")
    _alert(db, case, 1, SEP9 + 1000, T0 + timedelta(minutes=1))
    _decide(db, case, "dismiss", decided=T0, viewed=T0 + timedelta(hours=1))
    assert bts.load_decisions(db, as_of=date(2022, 9, 9)).empty


def test_unreviewed_cases_and_cases_after_the_replay_day_give_nothing(db) -> None:
    """ "Known by D" is the case's replay day, not the wall clock of the click."""
    reviewed_later = _case(db, "a1", "2022-09-10")
    _alert(db, reviewed_later, 1, SEP9 + DAY_MS, T0)
    _decide(db, reviewed_later, "escalate", decided=T0 + timedelta(minutes=1))
    unreviewed = _case(db, "a2", "2022-09-09")
    _alert(db, unreviewed, 2, SEP9 + 5000, T0)
    assert bts.load_decisions(db, as_of=date(2022, 9, 9)).empty
    assert bts.load_decisions(db, as_of=date(2022, 9, 10))["tx_id"].tolist() == [1]
