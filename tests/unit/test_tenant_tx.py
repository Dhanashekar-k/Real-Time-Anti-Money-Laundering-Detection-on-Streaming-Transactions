"""services/common/db.py: the tenant context is set with bound parameters, in the transaction.

CLAUDE.md rule 11 and D28: `app.bank_id`, `app.role` and `app.user_id` are set by
`set_config(name, value, true)` with bound parameters. A string-built `SET app.bank_id = '...'` is
an injection hole, and a setting that outlives its transaction would carry one bank's context to the
next pooled request.
"""

import ast
import inspect
from contextlib import contextmanager

import pytest

from services.common import db

pytestmark = pytest.mark.unit


class FakeConn:
    def __init__(self, log):
        self.log = log

    def execute(self, sql, params=None):
        self.log.append(("execute", sql, params))

    @contextmanager
    def transaction(self):
        self.log.append(("begin",))
        try:
            yield
        finally:
            self.log.append(("end",))


class FakePool:
    def __init__(self):
        self.log = []

    @contextmanager
    def connection(self):
        yield FakeConn(self.log)


def test_the_context_is_set_with_bound_parameters_before_the_body_runs():
    pool = FakePool()
    with db.tenant_tx(pool, "A", "analyst", "alice") as conn:
        conn.execute("SELECT 1")
    kinds = [e[0] for e in pool.log]
    assert kinds == ["begin", "execute", "execute", "end"]
    sql, params = pool.log[1][1], pool.log[1][2]
    assert params == ("A", "analyst", "alice")
    assert sql.count("%s") == 3 and "A" not in sql and "alice" not in sql
    assert sql.count("true") == 3  # every setting is transaction-local (is_local = true)
    for name in ("app.bank_id", "app.role", "app.user_id"):
        assert f"'{name}'" in sql


def test_a_value_that_looks_like_sql_is_only_ever_a_parameter():
    pool = FakePool()
    evil = "A'; DROP TABLE alerts; --"
    with db.tenant_tx(pool, evil, "analyst", "x"):
        pass
    sql, params = pool.log[1][1], pool.log[1][2]
    assert "DROP" not in sql and params[0] == evil


def test_the_module_never_builds_sql_from_strings():
    """No f-string, `.format` or `%` interpolation touches the statement that sets the context."""
    src = inspect.getsource(db)
    assert ".format(" not in src
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.JoinedStr):  # an f-string
            text = ast.unparse(node)
            assert "set_config" not in text and "app." not in text, text
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Mod):
            raise AssertionError("a `%` interpolation in services/common/db.py")


def test_a_role_other_than_the_two_known_ones_is_refused():
    with pytest.raises(ValueError, match="role"):
        with db.tenant_tx(FakePool(), "A", "root", "alice"):
            pass


def test_an_empty_bank_or_user_is_refused_rather_than_failing_open():
    for args in (("", "analyst", "alice"), ("A", "analyst", "")):
        with pytest.raises(ValueError):
            with db.tenant_tx(FakePool(), *args):
                pass


def test_the_service_dsn_never_names_the_superuser_or_the_api_role():
    dsn = db.service_dsn()
    assert "user=aml_service" in dsn or "aml_service:" in dsn
    assert "postgres:" not in dsn.split("@")[0] and "aml_api" not in dsn
