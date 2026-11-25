"""Thresholds come from `bank_thresholds` (M05 v2) and services never connect as the superuser."""

import pytest

from services.common import db
from services.common import thresholds as T

pytestmark = pytest.mark.integration


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def seed(pool, rows):
    with pool.connection() as c:
        for bank, version, value, active_from, *model in rows:
            c.execute(
                "INSERT INTO bank_thresholds "
                "(bank_id, threshold_version, threshold, active_from, model_version) "
                "VALUES (%s, %s, %s, %s::timestamptz, %s)",
                (bank, version, value, active_from, model[0] if model else "3"),
            )


def test_the_newest_row_per_bank_wins(svc_pool):
    seed(svc_pool, [
        ("A", "v1", 0.25, "2026-01-01"), ("A", "v2", 0.4, "2026-02-01"),
        ("B", "v1", 0.27, "2026-01-01"),
    ])  # fmt: skip
    got = T.load(svc_pool)
    assert got["A"].value == 0.4 and got["A"].version == "v2"
    assert got["B"].version == "v1"


def test_a_threshold_row_added_later_is_served_within_the_refresh_interval(svc_pool):
    clock = Clock()
    provider = T.ThresholdProvider(svc_pool, refresh_s=30, clock=clock)
    seed(svc_pool, [("A", "v1", 0.25, "2026-01-01")])
    assert provider.get()["A"].version == "v1"
    seed(svc_pool, [("A", "v2", 0.5, "2026-03-01")])
    clock.t += 29.0
    assert provider.get()["A"].version == "v1"  # not refreshed yet
    clock.t += 1.5
    assert provider.get()["A"].version == "v2"  # within 30 s of the insert, as the manual requires


def test_the_refresh_interval_is_at_most_thirty_seconds_by_default(svc_pool):
    assert T.ThresholdProvider(svc_pool).refresh_s <= 30


def test_a_failed_refresh_keeps_serving_the_last_known_thresholds(svc_pool):
    clock = Clock()
    provider = T.ThresholdProvider(svc_pool, refresh_s=30, clock=clock)
    seed(svc_pool, [("A", "v1", 0.25, "2026-01-01")])
    assert provider.get()["A"].value == 0.25
    provider.pool = None  # the next refresh raises
    clock.t += 31
    assert provider.get()["A"].value == 0.25
    assert provider.refresh_errors == 1


def test_no_threshold_at_all_at_the_first_load_is_an_error_not_an_empty_dict(svc_pool):
    with pytest.raises(T.NoThresholds):
        T.ThresholdProvider(svc_pool).get()


def test_the_yaml_seed_inserts_f1_optimal_once_with_no_approval(svc_pool, tmp_path):
    n = T.seed_from_yaml(svc_pool, "hi_small", mode="f1_optimal", version="m02-v3-f1")
    assert n == 2
    with svc_pool.connection() as c:
        rows = c.execute(
            "SELECT bank_id, threshold_version, approval_id FROM bank_thresholds ORDER BY bank_id"
        ).fetchall()
    assert rows == [("A", "m02-v3-f1", None), ("B", "m02-v3-f1", None)]
    assert T.seed_from_yaml(svc_pool, "hi_small", mode="f1_optimal", version="m02-v3-f1") == 0


def test_the_seeded_values_are_the_ones_in_the_yaml_not_retyped(svc_pool):
    from pathlib import Path

    import yaml

    doc = yaml.safe_load((Path(T.ROOT) / "config" / "thresholds_hi_small.yaml").read_text())
    T.seed_from_yaml(svc_pool, "hi_small", mode="f1_optimal", version="m02-v3-f1")
    got = T.load(svc_pool)
    for bank in ("A", "B"):
        assert got[bank].value == doc["banks"][bank]["f1_optimal"]["threshold"]


def test_services_connect_as_aml_service_never_the_superuser(svc_pool):
    with svc_pool.connection() as c:
        cur, sess, is_super = c.execute(
            "SELECT current_user, session_user, "
            "(SELECT rolsuper FROM pg_roles WHERE rolname = current_user)"
        ).fetchone()
    assert (cur, sess, is_super) == ("aml_service", "aml_service", False)


def test_the_api_role_cannot_read_the_outbox_through_the_service_login(svc_pool):
    """aml_service bypasses RLS and writes the outbox; the API role has no grant on it (rule 11)."""
    with svc_pool.connection() as c:
        assert c.execute(
            "SELECT rolbypassrls FROM pg_roles WHERE rolname = 'aml_service'"
        ).fetchone()[0]
        assert not c.execute(
            "SELECT has_table_privilege('aml_api', 'case_jobs', 'SELECT')"
        ).fetchone()[0]


def test_the_service_dsn_has_no_superuser(monkeypatch):
    assert db.service_dsn().startswith("postgresql://aml_service:")


def test_the_model_a_threshold_was_tuned_for_is_read_from_its_column_not_the_version_string(
    svc_pool,
):
    seed(
        svc_pool,
        [
            (
                "A",
                "hi_small-v9-f1_optimal",
                0.25,
                "2026-01-01",
                "3",
            ),  # the string says 9, the column 3
            ("B", "approval-17", 0.3, "2026-01-01", "4"),  # a string with no model in it at all
        ],
    )
    got = T.load(svc_pool)
    assert got["A"].model_version == "3" and got["B"].model_version == "4"


def test_the_yaml_seed_records_the_model_the_values_were_tuned_for(svc_pool):
    T.seed_from_yaml(svc_pool, "hi_small", mode="f1_optimal", version="a-version-with-no-model")
    with svc_pool.connection() as c:
        got = c.execute("SELECT DISTINCT model_version FROM bank_thresholds").fetchall()
    assert got == [("3",)]  # meta.model_version of config/thresholds_hi_small.yaml


def test_a_threshold_row_without_a_model_is_refused_by_the_database(svc_pool):
    import psycopg

    with pytest.raises(psycopg.errors.NotNullViolation), svc_pool.connection() as c:
        c.execute(
            "INSERT INTO bank_thresholds (bank_id, threshold_version, threshold) "
            "VALUES ('A', 'v1', 0.3)"
        )


def test_tenant_context_does_not_survive_into_the_next_transaction_on_the_same_connection(svc_pool):
    """Real Postgres, one pooled connection: the setting is transaction-local (rule 11)."""
    from psycopg_pool import ConnectionPool

    from services.common import db

    pool = ConnectionPool(svc_pool.conninfo, min_size=1, max_size=1, open=True)  # ONE connection
    try:
        with db.tenant_tx(pool, "A", "analyst", "alice") as conn:
            inside = conn.execute("SELECT current_setting('app.bank_id', true)").fetchone()[0]
        with pool.connection() as conn, conn.transaction():
            after = conn.execute("SELECT current_setting('app.bank_id', true)").fetchone()[0]
            pid_after = conn.execute("SELECT pg_backend_pid()").fetchone()[0]
        with db.tenant_tx(pool, "A", "analyst", "alice") as conn:
            pid_inside = conn.execute("SELECT pg_backend_pid()").fetchone()[0]
    finally:
        pool.close()
    assert inside == "A"
    assert after in ("", None)  # gone with the transaction
    assert pid_after == pid_inside  # and it really was the same backend connection
