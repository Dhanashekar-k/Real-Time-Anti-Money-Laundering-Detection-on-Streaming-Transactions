"""Postgres contracts against the local stack (`make up`): schema, init, tenant isolation."""

import os
import subprocess
import uuid
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from eval.m05_isolation import CONTROLS_2_3

pytestmark = pytest.mark.integration

CONTRACTS = Path(__file__).resolve().parents[2] / "contracts"
HOST, PORT = "localhost", 5432
# Local-dev defaults from infra/compose/docker-compose.yml; override with the same env vars.
ADMIN_PW = os.environ.get("AML_PG_PASSWORD", "postgres")
API_PW = os.environ.get("AML_API_DB_PASSWORD", "aml_api_dev")
SERVICE_PW = os.environ.get("AML_SERVICE_DB_PASSWORD", "aml_service_dev")

EXPECTED_TABLES = {
    "alerts",
    "cases",
    "case_jobs",
    "case_evidence",
    "case_drafts",
    "decisions",
    "audit_log",
    "study_events",
    "draft_feedback",
    "qa_samples",
    "approvals",
    "bank_thresholds",
}


def _connect(dbname: str, user: str = "postgres", password: str = ADMIN_PW) -> psycopg.Connection:
    return psycopg.connect(
        host=HOST, port=PORT, dbname=dbname, user=user, password=password, autocommit=True
    )


@pytest.fixture
def throwaway_db() -> Iterator[str]:
    """An empty database, dropped afterwards. The contracts say to run the RLS test on one."""
    name = f"aml_test_{uuid.uuid4().hex[:8]}"
    with _connect("postgres") as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        yield name
    finally:
        with _connect("postgres") as admin:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


def _apply(dbname: str, filename: str) -> None:
    with _connect(dbname) as conn:
        conn.execute((CONTRACTS / filename).read_text())


def _public_tables(dbname: str) -> set[str]:
    with _connect(dbname) as conn:
        rows = conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
        ).fetchall()
    return {r[0] for r in rows}


def test_schema_applies_clean(throwaway_db: str) -> None:
    _apply(throwaway_db, "postgres_schema.sql")
    missing = EXPECTED_TABLES - _public_tables(throwaway_db)
    assert not missing, f"tables missing after applying postgres_schema.sql: {sorted(missing)}"


def test_rls_isolation(throwaway_db: str) -> None:
    _apply(throwaway_db, "postgres_schema.sql")
    _apply(throwaway_db, "rls_isolation_test.sql")  # raises on the first broken rule


def test_rls_test_catches_disabled_rls(throwaway_db: str) -> None:
    """Negative control: with RLS off on `cases`, the isolation test must fail."""
    _apply(throwaway_db, "postgres_schema.sql")
    with _connect(throwaway_db) as conn:
        conn.execute("ALTER TABLE cases DISABLE ROW LEVEL SECURITY")
    with pytest.raises(psycopg.errors.RaiseException):
        _apply(throwaway_db, "rls_isolation_test.sql")


def test_init_created_all_databases() -> None:
    with _connect("postgres") as conn:
        names = {r[0] for r in conn.execute("SELECT datname FROM pg_database").fetchall()}
    assert {"aml", "mlflow", "airflow", "iceberg_catalog"} <= names


def test_init_applied_schema_to_aml() -> None:
    assert EXPECTED_TABLES <= _public_tables("aml")


def _security_snapshot(dbname: str) -> dict[str, list[tuple]]:
    """Everything tenant isolation (rule 11) rests on: RLS flags, policies and grants."""
    queries = {
        "rls_flags": (
            "SELECT relname, relrowsecurity, relforcerowsecurity FROM pg_class "
            "WHERE relnamespace = 'public'::regnamespace AND relkind = 'r' ORDER BY 1"
        ),
        "policies": (
            "SELECT tablename, policyname, cmd, roles::text, qual, with_check FROM pg_policies "
            "WHERE schemaname = 'public' ORDER BY 1, 2"
        ),
        "grants": (
            "SELECT grantee, table_name, privilege_type FROM information_schema.role_table_grants "
            "WHERE table_schema = 'public' AND grantee IN ('aml_api', 'aml_service') "
            "ORDER BY 1, 2, 3"
        ),
        # contract 2.3 rules live in constraints too (maker-checker, draft-of-case, reason codes)
        "constraints": (
            "SELECT conrelid::regclass::text, conname, pg_get_constraintdef(oid) "
            "FROM pg_constraint WHERE connamespace = 'public'::regnamespace "
            "AND contype IN ('c', 'f', 'u', 'p') ORDER BY 1, 2"
        ),
        "indexes": (
            "SELECT tablename, indexname, indexdef FROM pg_indexes "
            "WHERE schemaname = 'public' ORDER BY 1, 2"
        ),
        "column_grants": (
            "SELECT grantee, table_name, column_name, privilege_type "
            "FROM information_schema.role_column_grants "
            "WHERE table_schema = 'public' AND grantee IN ('aml_api', 'aml_service') "
            "ORDER BY 1, 2, 3, 4"
        ),
        "columns": (
            "SELECT table_name, column_name, data_type, is_nullable "
            "FROM information_schema.columns WHERE table_schema = 'public' ORDER BY 1, 2"
        ),
    }
    with _connect(dbname) as conn:
        return {name: conn.execute(q).fetchall() for name, q in queries.items()}


def test_live_aml_security_matches_the_contract(throwaway_db: str) -> None:
    """The init scripts run only on an empty volume, so a later edit to the contract never
    reaches the running `aml` database. This catches that drift (policies, RLS flags, grants)."""
    _apply(throwaway_db, "postgres_schema.sql")
    fresh, live = _security_snapshot(throwaway_db), _security_snapshot("aml")
    for part in fresh:
        assert live[part] == fresh[part], (
            f"live `aml` {part} differ from contracts/postgres_schema.sql: the database was "
            "initialised from an older contract. Apply the change, or `make nuke-local && make up`."
        )


CONTRACT_2_2 = "1b14379:contracts/postgres_schema.sql"


def test_a_2_2_database_is_migrated_to_exactly_the_new_contract(throwaway_db: str) -> None:
    """The schema file is also the migration: over the committed 2.2 file it must end in the same
    policies, grants, constraints and columns as a fresh one, and a second run changes nothing."""
    old = subprocess.run(
        ["git", "show", CONTRACT_2_2], cwd=CONTRACTS.parent, capture_output=True, text=True
    )
    if old.returncode:
        pytest.skip("contract 2.2 is not in this clone (shallow checkout)")
    with _connect(throwaway_db) as conn:
        conn.execute(old.stdout)
    _apply(throwaway_db, "postgres_schema.sql")
    migrated = _security_snapshot(throwaway_db)
    _apply(throwaway_db, "postgres_schema.sql")
    assert _security_snapshot(throwaway_db) == migrated

    name = f"{throwaway_db}_fresh"
    with _connect("postgres") as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        _apply(name, "postgres_schema.sql")
        fresh = _security_snapshot(name)
    finally:
        with _connect("postgres") as admin:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )
    for part in fresh:
        assert migrated[part] == fresh[part], f"migrated {part} differ from a fresh database"


@pytest.mark.parametrize("control", sorted(CONTROLS_2_3))
def test_rls_test_catches_each_broken_2_3_rule(throwaway_db: str, control: str) -> None:
    """Negative controls: with one new rule broken, the isolation test must fail."""
    breakage, expected_check = CONTROLS_2_3[control]
    _apply(throwaway_db, "postgres_schema.sql")
    with _connect(throwaway_db) as conn:
        conn.execute(breakage)
    with pytest.raises(psycopg.errors.RaiseException, match=rf"\b{expected_check}\b"):
        _apply(throwaway_db, "rls_isolation_test.sql")


def test_a_migration_that_fails_leaves_the_old_rules_in_place(throwaway_db: str) -> None:
    """A 2.2 row that 2.3 forbids ('ann' approved by 'Ann') stops the file with nothing changed."""
    old = subprocess.run(
        ["git", "show", CONTRACT_2_2], cwd=CONTRACTS.parent, capture_output=True, text=True
    )
    if old.returncode:
        pytest.skip("contract 2.2 is not in this clone (shallow checkout)")
    with _connect(throwaway_db) as conn:
        conn.execute(old.stdout)
        conn.execute(
            "INSERT INTO approvals (bank_id, kind, payload, status, proposed_by, decided_by) "
            "VALUES ('A', 'threshold_change', '{}', 'approved', 'ann', 'Ann')"
        )
    before = _security_snapshot(throwaway_db)
    with pytest.raises(psycopg.errors.CheckViolation):
        _apply(throwaway_db, "postgres_schema.sql")
    assert _security_snapshot(throwaway_db) == before


@pytest.mark.parametrize(
    ("role", "password", "bypass_rls"),
    [("aml_api", API_PW, False), ("aml_service", SERVICE_PW, True)],
)
def test_init_roles_can_log_in(role: str, password: str, bypass_rls: bool) -> None:
    with _connect("aml", user=role, password=password) as conn:
        row = conn.execute(
            "SELECT current_user, r.rolsuper, r.rolbypassrls FROM pg_roles r "
            "WHERE r.rolname = current_user"
        ).fetchone()
    assert row == (role, False, bypass_rls)


def test_bank_thresholds_names_the_model_and_an_old_table_is_backfilled(throwaway_db: str) -> None:
    """Contract 2.1 (D60): `model_version` is a column, not a regex over the version string. The
    schema file is also the migration: re-applied to a table of the old shape it adds the column,
    backfills it from `-v<N>-` in the version and then makes it NOT NULL."""
    _apply(throwaway_db, "postgres_schema.sql")
    with _connect(throwaway_db) as conn:
        col = conn.execute(
            "SELECT is_nullable FROM information_schema.columns "
            "WHERE table_name = 'bank_thresholds' AND column_name = 'model_version'"
        ).fetchone()
        assert col == ("NO",)  # NOT NULL: a row cannot silently apply to any model
        conn.execute("ALTER TABLE bank_thresholds DROP COLUMN model_version")  # the old shape
        conn.execute(
            "INSERT INTO bank_thresholds (bank_id, threshold_version, threshold) VALUES "
            "('A', 'hi_small-v3-f1_optimal', 0.3), ('B', 'hi_medium-v12-budget', 0.4)"
        )
    _apply(throwaway_db, "postgres_schema.sql")
    with _connect(throwaway_db) as conn:
        got = conn.execute(
            "SELECT bank_id, model_version FROM bank_thresholds ORDER BY bank_id"
        ).fetchall()
    assert got == [("A", "3"), ("B", "12")]


def test_a_threshold_version_that_names_no_model_cannot_be_migrated_silently(
    throwaway_db: str,
) -> None:
    _apply(throwaway_db, "postgres_schema.sql")
    with _connect(throwaway_db) as conn:
        conn.execute("ALTER TABLE bank_thresholds DROP COLUMN model_version")
        conn.execute(
            "INSERT INTO bank_thresholds (bank_id, threshold_version, threshold) "
            "VALUES ('A', 'approval-17', 0.3)"
        )
    with pytest.raises(psycopg.errors.NotNullViolation):
        _apply(throwaway_db, "postgres_schema.sql")  # a person must say which model it is for
