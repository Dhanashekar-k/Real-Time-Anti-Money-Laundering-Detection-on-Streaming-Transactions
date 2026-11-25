"""Fixtures for the integration tests that need the local Postgres (`make up`)."""

import os
import uuid
from collections.abc import Iterator
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

CONTRACTS = Path(__file__).resolve().parents[2] / "contracts"
ADMIN_PW = os.environ.get("AML_PG_PASSWORD", "postgres")  # local-dev default of the compose file


def admin(dbname: str = "postgres") -> psycopg.Connection:
    return psycopg.connect(
        host="localhost", port=5432, dbname=dbname, user="postgres", password=ADMIN_PW,
        autocommit=True,
    )  # fmt: skip


@pytest.fixture
def scratch_db() -> Iterator[str]:
    """A database with the contracts schema applied, dropped afterwards (never the live `aml`)."""
    name = f"aml_it_{uuid.uuid4().hex[:8]}"
    with admin() as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        with admin(name) as conn:
            conn.execute((CONTRACTS / "postgres_schema.sql").read_text())
        yield name
    finally:
        with admin() as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture
def svc_pool(scratch_db: str) -> Iterator[object]:
    """A pool of `aml_service` connections to the scratch database."""
    from services.common import db

    pool = db.service_pool(dbname=scratch_db)
    try:
        yield pool
    finally:
        pool.close()
