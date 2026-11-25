"""Scratch pieces for M05 runs: a throwaway database, service processes, and a catch-up wait.

Every run (hot swap, idempotency, latency matrix) gets its OWN database and topic prefix, so the
`alerts` table's unique key on `tx_id` cannot suppress one run's alerts because of an earlier run's,
and nothing touches the live `aml` database or the real topics.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
ADMIN_PW = os.environ.get("AML_PG_PASSWORD", "postgres")  # the compose file's local-dev default


def admin(dbname: str = "postgres") -> Any:
    import psycopg

    return psycopg.connect(
        host="localhost", port=5432, dbname=dbname, user="postgres", password=ADMIN_PW,
        autocommit=True,
    )  # fmt: skip


@contextmanager
def scratch_database(prefix: str = "aml_run") -> Iterator[str]:
    """A database with the contracts schema, dropped on exit."""
    from psycopg import sql

    name = f"{prefix}_{uuid.uuid4().hex[:8]}"
    with admin() as c:
        c.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        with admin(name) as c:
            c.execute((CONTRACTS / "postgres_schema.sql").read_text())
        yield name
    finally:
        with admin() as c:
            c.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


def start_service(module: str, args: list[str], log: Path) -> subprocess.Popen:
    log.parent.mkdir(parents=True, exist_ok=True)
    return subprocess.Popen(
        [sys.executable, "-m", module, *args],
        cwd=ROOT, stdout=open(log, "ab"), stderr=subprocess.STDOUT, start_new_session=True,
    )  # fmt: skip


def stop_service(proc: subprocess.Popen, wait_s: float = 30) -> int | None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(wait_s)
        except subprocess.TimeoutExpired:
            proc.kill()
    return proc.returncode


def wait_caught_up(
    topic: str,
    group: str,
    brokers: str,
    timeout_s: float,
    procs: list[subprocess.Popen] | None = None,
) -> float:
    """Wait until `group` has committed every message of `topic`; returns the seconds it took.

    Raises if a service process died or the wait times out. `topic` must be non-transactional.
    """
    from ops import realtime

    start = time.monotonic()
    while time.monotonic() - start < timeout_s:
        for p in procs or []:
            if p.poll() is not None:
                raise RuntimeError(f"a service exited ({p.returncode}) while waiting for {group}")
        end = realtime.high_watermark_total(topic, brokers)
        got = realtime.committed_total(topic, group, brokers)
        if got is not None and got >= end:
            return time.monotonic() - start
        time.sleep(1)
    raise TimeoutError(f"{group} did not catch up on {topic} in {timeout_s:.0f} s")
