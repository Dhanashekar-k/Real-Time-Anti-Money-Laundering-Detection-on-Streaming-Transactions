"""Database access for the services.

`tenant_tx` is the ONLY way the API sets its tenant context (CLAUDE.md rule 11, D28). It uses bound
parameters and `set_config(..., true)`, so a setting lasts until the transaction ends and a pooled
connection cannot carry one bank's context into the next request. `service_pool` is for the internal
services, which connect as `aml_service` (BYPASSRLS, no user input), never as `postgres`.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from urllib.parse import quote

from services.common import settings

ROLES = ("analyst", "supervisor")

_SET_CONTEXT = (
    "SELECT set_config('app.bank_id', %s, true), "
    "set_config('app.role', %s, true), "
    "set_config('app.user_id', %s, true)"
)


@contextmanager
def tenant_tx(pool: Any, bank_id: str, role: str, user_id: str) -> Iterator[Any]:
    """A transaction with `app.bank_id`, `app.role` and `app.user_id` set; yields the connection.

    Empty values and unknown roles are refused here, so a caller's mistake cannot reach the database
    as a value the policies read as "no tenant".
    """
    if not bank_id or not user_id:
        raise ValueError("bank_id and user_id must be non-empty")
    if role not in ROLES:
        raise ValueError(f"role must be one of {ROLES}, got {role!r}")
    with pool.connection() as conn, conn.transaction():
        conn.execute(_SET_CONTEXT, (bank_id, role, user_id))
        yield conn


def _dsn(user: str, password: str) -> str:
    return (
        f"postgresql://{user}:{quote(password, safe='')}"
        f"@{settings.DB_HOST}:{settings.DB_PORT}/{settings.DB_NAME}"
    )


def _pool(dsn: str, min_size: int, max_size: int, dbname: str | None) -> Any:
    from psycopg_pool import ConnectionPool

    if dbname:
        dsn = dsn.rsplit("/", 1)[0] + "/" + dbname
    return ConnectionPool(dsn, min_size=min_size, max_size=max_size, open=True)


def service_dsn() -> str:
    """The connection string of the internal services: user `aml_service`."""
    return _dsn(settings.SERVICE_DB_USER, settings.SERVICE_DB_PASSWORD)


def service_pool(min_size: int = 1, max_size: int = 4, dbname: str | None = None) -> Any:
    """A psycopg 3 pool for a service. `dbname` selects a scratch database (tests, runs)."""
    return _pool(service_dsn(), min_size, max_size, dbname)


def api_dsn() -> str:
    """The connection string of a request on a reviewer's behalf: user `aml_api`."""
    return _dsn(settings.API_DB_USER, settings.API_DB_PASSWORD)


def api_pool(min_size: int = 1, max_size: int = 4, dbname: str | None = None) -> Any:
    """The pool to hand to `tenant_tx`: row-level security applies to everything on it."""
    return _pool(api_dsn(), min_size, max_size, dbname)
