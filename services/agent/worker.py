"""The draft worker (M06 §5, D13): claim a job, build the evidence, call the model, validate, store.

    case_jobs (queued) -> claim (FOR UPDATE SKIP LOCKED) -> evidence -> policy -> case_drafts
                       -> cases.status ready | needs_review -> job done

N workers (threads) share one Postgres pool. An exception puts the job back with a doubling backoff
and fails it after `max_attempts` claims (the case goes to review: the UI shows the evidence
without a narrative); a reaper requeues a `running` job whose lock is older than `stale_after_s`.

A claim owns its job through the job's `attempts` number, which no two claims of a job share (worker
names repeat across processes). While a job is processed its lock is refreshed, so the reaper takes
only jobs whose worker is gone, and a result is written only by the claim that still holds the job.
Each model call's row is stored as soon as it returns, so a paid call stays on the books even when
a later step fails (the next claim still drafts from the start).
Two switches in `config/agent.yaml` bound the spend: `enabled` (false: nothing is claimed and no
API call is made) and `sample_rate` (jobs outside the sample are skipped without a call).

Run: `make agent` (needs `--spend` to call the real API).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from services.agent import client, drafts, evidence, prompt


class LeaseLost(RuntimeError):
    """The job was reaped and is no longer this claim's: its result must not be written."""


class WorkerError(RuntimeError):
    """One or more worker threads hit an error outside a job's own failure handling."""

    def __init__(self, errors: list[str], counts: dict[str, int]) -> None:
        super().__init__(f"{len(errors)} worker error(s), the first: {errors[0]}")
        self.errors, self.counts = errors, counts


def _log(event: str, **fields: Any) -> None:
    print(json.dumps({"event": event, **fields}, default=str), file=sys.stderr, flush=True)


class SpendCap:
    """A dollar ceiling for one worker process (`--max-usd`, the demo's `DEMO_LLM=1`).

    Every stored attempt adds its cost; once the total has reached the cap no worker claims
    another job. A call already in flight finishes, so the overshoot is at most one case per
    worker (the demo runs one worker). `spent` may start above zero: the cluster worker (M14,
    `--count-stored-spend`) starts from what `case_drafts` already holds, so a restarted Pod does
    not get a fresh allowance."""

    def __init__(self, max_usd: Decimal, spent: Decimal = Decimal(0)) -> None:
        self.max_usd = max_usd
        self.spent = spent
        self._lock = threading.Lock()

    def add(self, usd: Decimal) -> None:
        with self._lock:
            self.spent += usd

    def exhausted(self) -> bool:
        with self._lock:
            return self.spent >= self.max_usd


@dataclass
class WorkerDeps:
    pool: Any
    source: evidence.TxSource
    transport: client.Transport
    prices: client.Prices
    cfg: client.AgentConfig
    cap: SpendCap | None = None


def stored_spend(conn: Any) -> Decimal:
    """What every attempt already stored in this database cost (`case_drafts.cost_usd`)."""
    row = conn.execute("SELECT COALESCE(SUM(cost_usd), 0) FROM case_drafts").fetchone()
    return Decimal(row[0])


def sampled(case_id: int, rate: float) -> bool:
    """A stable, uniform decision per case: the same cases are in the sample on every run."""
    digest = hashlib.sha256(str(case_id).encode()).digest()
    return int.from_bytes(digest[:8], "big") / 2**64 < rate


def claim_job(conn: Any, worker_id: str) -> tuple[int, int, int] | None:
    """Claim the oldest available draft job: (job, case, claim number), or None. Run inside a
    transaction. The claim number is the job's `attempts` after this claim."""
    row = conn.execute(
        "UPDATE case_jobs SET status = 'running', locked_by = %s, locked_at = now(), "
        "attempts = attempts + 1 "
        "WHERE job_id = (SELECT job_id FROM case_jobs WHERE status = 'queued' AND kind = 'draft' "
        "AND available_at <= now() ORDER BY job_id FOR UPDATE SKIP LOCKED LIMIT 1) "
        "RETURNING job_id, case_id, attempts",
        (worker_id,),
    ).fetchone()
    return None if row is None else (row[0], row[1], row[2])


def holds_job(conn: Any, job_id: int, claim: int) -> bool:
    """Whether this claim still owns the job. Locks the row until the transaction ends."""
    row = conn.execute(
        "SELECT 1 FROM case_jobs WHERE job_id = %s AND status = 'running' AND attempts = %s "
        "FOR UPDATE",
        (job_id, claim),
    ).fetchone()
    return row is not None


@contextmanager
def _lock_kept_fresh(deps: WorkerDeps, job_id: int, claim: int) -> Iterator[None]:
    """Refresh the job's `locked_at` three times per stale limit while the block runs."""
    done = threading.Event()

    def beat() -> None:
        while not done.wait(deps.cfg.stale_after_s / 3):
            try:
                with deps.pool.connection() as conn, conn.transaction():
                    conn.execute(
                        "UPDATE case_jobs SET locked_at = now() WHERE job_id = %s "
                        "AND status = 'running' AND attempts = %s",
                        (job_id, claim),
                    )
            except Exception as exc:  # noqa: BLE001 - the next beat tries again
                _log("lock_refresh_failed", job_id=job_id, error=f"{type(exc).__name__}: {exc}")

    thread = threading.Thread(target=beat, daemon=True)
    thread.start()
    try:
        yield
    finally:
        done.set()
        thread.join()


def fail_job(conn: Any, job_id: int, case_id: int, error: str, cfg: client.AgentConfig) -> None:
    """Back the job off, or fail it for good when it has used its attempts."""
    attempts = conn.execute(
        "SELECT attempts FROM case_jobs WHERE job_id = %s FOR UPDATE", (job_id,)
    ).fetchone()[0]
    if attempts >= cfg.max_attempts:
        conn.execute(
            "UPDATE case_jobs SET status = 'failed', last_error = %s, locked_by = NULL, "
            "locked_at = NULL WHERE job_id = %s",
            (error, job_id),
        )
        drafts.finish_case(
            conn,
            case_id,
            "needs_review",
            {"reason": "job_failed", "attempts": attempts, "error": error},
        )
        return
    delay_s = float(cfg.backoff_base_s * 2 ** (attempts - 1))
    conn.execute(
        "UPDATE case_jobs SET status = 'queued', last_error = %s, locked_by = NULL, "
        "locked_at = NULL, available_at = now() + make_interval(secs => %s) WHERE job_id = %s",
        (error, delay_s, job_id),
    )


def requeue_stale(conn: Any, cfg: client.AgentConfig) -> int:
    """The reaper: a job `running` for longer than `stale_after_s` lost its worker. It goes back to
    the queue, or fails if it has no attempt left. Returns how many jobs it touched."""
    rows = conn.execute(
        "UPDATE case_jobs SET status = CASE WHEN attempts >= %s THEN 'failed' ELSE 'queued' END, "
        "last_error = 'reaped: running for more than ' || %s || ' s', locked_by = NULL, "
        "locked_at = NULL "
        "WHERE status = 'running' AND locked_at < now() - make_interval(secs => %s) "
        "RETURNING case_id, status",
        (cfg.max_attempts, str(cfg.stale_after_s), float(cfg.stale_after_s)),
    ).fetchall()
    for case_id, status in rows:
        if status == "failed":
            drafts.finish_case(
                conn, case_id, "needs_review", {"reason": "job_reaped_out_of_attempts"}
            )
    return len(rows)


def _process(deps: WorkerDeps, job_id: int, case_id: int, claim: int) -> None:
    cfg = deps.cfg
    with deps.pool.connection() as conn, conn.transaction():
        ev = evidence.build_case_evidence(conn, case_id, deps.source)
        alerts, total = drafts.load_alert_summaries(conn, case_id)
        conn.execute(
            "UPDATE cases SET status = 'drafting', updated_at = now() WHERE case_id = %s",
            (case_id,),
        )
    ctx = client.CaseContext(
        system=prompt.system_text(cfg.prompt_version),
        user=prompt.render_user(ev, alerts, total, cfg.prompt_version),
        evidence=ev,
    )

    def store(attempt: client.Attempt) -> None:
        if deps.cap is not None:
            deps.cap.add(attempt.cost_usd)
        with deps.pool.connection() as conn, conn.transaction():
            drafts.store_attempts(conn, case_id, cfg.prompt_version, [attempt])

    result = client.POLICIES[cfg.policy](  # the paid part
        deps.transport, ctx, deps.prices, cfg, on_attempt=store
    )
    with deps.pool.connection() as conn, conn.transaction():
        if not holds_job(conn, job_id, claim):
            raise LeaseLost(f"job {job_id}: claim {claim} no longer holds it")
        drafts.finish_case(
            conn,
            case_id,
            "ready" if result.final_status == "pass" else "needs_review",
            {
                "job_id": job_id,
                "policy": cfg.policy,
                "draft_attempts": len(result.attempts),
                "reached_sonnet": result.reached_sonnet,
                "cost_usd": str(result.cost_usd),
            },
        )
        conn.execute(
            "UPDATE case_jobs SET status = 'done', last_error = NULL WHERE job_id = %s", (job_id,)
        )


# Prometheus metrics, created by `serve_metrics` (the `--metrics-port` option); None = not served.
_METRICS: dict[str, Any] | None = None


def serve_metrics(port: int) -> None:
    from prometheus_client import Counter, Histogram, start_http_server

    global _METRICS
    _METRICS = {
        "in": Counter("records_in_total", "case jobs claimed"),
        "out": Counter("records_out_total", "case jobs finished (drafted)"),
        # unlabelled: the leakage scan (tests/leakage) bans the word "labels" in services/agent. The
        # exception class of a failure is in case_jobs.last_error and the worker_error log line.
        "errors": Counter("errors_total", "job failures (the class is in case_jobs.last_error)"),
        "seconds": Histogram("batch_seconds", "seconds per job, claim to done"),
    }
    start_http_server(port)


def work_once(deps: WorkerDeps, worker_id: str) -> bool:
    """Claim and handle one job. False when there was nothing to claim (or the spend cap is hit)."""
    if deps.cap is not None and deps.cap.exhausted():
        return False
    with deps.pool.connection() as conn, conn.transaction():
        job = claim_job(conn, worker_id)
        if job is None:
            return False
        job_id, case_id, claim = job
        if not sampled(case_id, deps.cfg.sample_rate):
            conn.execute(
                "UPDATE case_jobs SET status = 'skipped', locked_by = NULL, locked_at = NULL "
                "WHERE job_id = %s",
                (job_id,),
            )
            return True
    t0 = time.monotonic()
    if _METRICS:
        _METRICS["in"].inc()
    try:
        with _lock_kept_fresh(deps, job_id, claim):
            _process(deps, job_id, case_id, claim)
        if _METRICS:
            _METRICS["out"].inc()
            _METRICS["seconds"].observe(time.monotonic() - t0)
    except LeaseLost as exc:
        _log("lease_lost", job_id=job_id, case_id=case_id, error=str(exc))
    except Exception as exc:  # noqa: BLE001 - any failure backs the job off, none is swallowed
        error = f"{type(exc).__name__}: {exc}"
        if _METRICS:
            _METRICS["errors"].inc()
        with deps.pool.connection() as conn, conn.transaction():
            if holds_job(conn, job_id, claim):
                fail_job(conn, job_id, case_id, error, deps.cfg)
            else:
                _log("lease_lost", job_id=job_id, case_id=case_id, error=error)
    return True


def run_workers(
    deps: WorkerDeps,
    n: int | None = None,
    *,
    follow: bool = False,
    stop: threading.Event | None = None,
    idle_s: float = 2.0,
) -> dict[str, int]:
    """Run `n` workers (default `cfg.workers`) and return the jobs each handled.

    Drain mode (default) ends when no job is claimable; `follow` keeps polling until `stop` is set.
    A disabled agent (`enabled: false`) returns at once: nothing is claimed, no model is called.
    The reaper runs at the start and then every half stale limit. An error outside a job's own
    failure handling (the database is gone) is logged; drain mode stops that thread, `follow` mode
    waits and goes on. Either way `WorkerError` is raised once the threads have ended.
    """
    if not deps.cfg.enabled:
        return {}
    n = n or deps.cfg.workers
    stop = stop or threading.Event()
    counts: dict[str, int] = {}
    lock = threading.Lock()
    errors: list[str] = []
    next_reap = 0.0

    def reap_if_due() -> None:
        nonlocal next_reap
        with lock:
            if time.monotonic() < next_reap:
                return
            next_reap = time.monotonic() + deps.cfg.stale_after_s / 2
        with deps.pool.connection() as conn, conn.transaction():
            requeue_stale(conn, deps.cfg)

    reap_if_due()

    def loop(worker_id: str) -> None:
        done = 0
        while not stop.is_set():
            try:
                reap_if_due()
                worked = work_once(deps, worker_id)
            except Exception as exc:  # noqa: BLE001 - reported after the join, never lost
                error = f"{type(exc).__name__}: {exc}"
                _log("worker_error", worker=worker_id, error=error)
                with lock:
                    errors.append(error)
                if not follow:
                    break
                stop.wait(idle_s)
                continue
            if worked:
                done += 1
            elif follow:
                stop.wait(idle_s)
            else:
                break
        with lock:
            counts[worker_id] = done

    threads = [threading.Thread(target=loop, args=(f"agent-{i}",)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    handled = {k: v for k, v in counts.items() if v}
    if errors:
        raise WorkerError(errors, handled)
    return handled


def main(argv: list[str] | None = None) -> int:
    from services.common import db, settings

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--db", default=settings.DB_NAME, help="the case database (default: aml)")
    p.add_argument("--ds", default="hi_small", help="the lake dataset the evidence is read from")
    p.add_argument("--workers", type=int, default=None)
    p.add_argument("--follow", action="store_true", help="keep polling instead of draining")
    p.add_argument("--spend", action="store_true", help="allow calls to the real, paid API")
    p.add_argument("--metrics-port", type=int, default=0, help="serve Prometheus /metrics")
    p.add_argument(
        "--enable", action="store_true", help="act as `enabled: true` for this process only"
    )
    p.add_argument("--max-usd", type=Decimal, default=None, help="stop claiming at this spend")
    p.add_argument(
        "--count-stored-spend",
        action="store_true",
        help="start --max-usd from the cost already stored in case_drafts (a session's cap that a "
        "restart does not reset)",
    )
    args = p.parse_args(argv)
    if args.metrics_port:
        serve_metrics(args.metrics_port)
    cfg = client.AgentConfig.default()
    if args.enable:
        cfg = cfg.replace(enabled=True)
    if not cfg.enabled:
        print("agent disabled (config/agent.yaml: enabled: false): no job claimed, no API call")
        return 0
    pool = db.service_pool(max_size=(args.workers or cfg.workers) + 2, dbname=args.db)
    try:
        with pool.connection() as conn:
            queued = conn.execute(
                "SELECT count(*) FROM case_jobs WHERE status = 'queued'"
            ).fetchone()[0]
        if not args.spend:
            print(
                f"{queued} job(s) queued in {args.db}. Each calls the paid API: "
                "re-run with --spend to proceed"
            )
            return 2
        source = evidence.ArrowTxSource(
            evidence.IcebergDayLoader(evidence.open_lake_table(args.ds))
        )
        cap = None
        if args.max_usd is not None:
            with pool.connection() as conn:
                already = stored_spend(conn) if args.count_stored_spend else Decimal(0)
            cap = SpendCap(args.max_usd, already)
            print(f"spend cap ${args.max_usd}, already spent ${already}", flush=True)
        deps = WorkerDeps(pool, source, client.transport_from_env(), client.load_prices(), cfg, cap)
        t0 = time.monotonic()
        try:
            counts, failed = run_workers(deps, args.workers, follow=args.follow), None
        except WorkerError as exc:
            counts, failed = exc.counts, exc
        print(f"handled {sum(counts.values())} job(s) in {time.monotonic() - t0:.1f}s: {counts}")
        if failed is not None:
            print(failed, file=sys.stderr)
            return 1
    finally:
        pool.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
