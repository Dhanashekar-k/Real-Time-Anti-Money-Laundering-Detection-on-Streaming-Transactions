"""The draft worker (M06 §5, D13): claim a job, build the evidence, call the model, validate, store.

    case_jobs (queued) -> claim (FOR UPDATE SKIP LOCKED) -> evidence -> policy -> case_drafts
                       -> cases.status ready | needs_review -> job done

N workers (threads) share one Postgres pool. An exception puts the job back with a doubling backoff
and fails it after `max_attempts` claims (the case goes to review: the UI shows the evidence
without a narrative); a reaper requeues a job that has been `running` longer than `stale_after_s`.
Two switches in `config/agent.yaml` bound the spend: `enabled` (false: nothing is claimed and no
API call is made) and `sample_rate` (jobs outside the sample are skipped without a call).

Run: `make agent` (needs `--spend` to call the real API).
"""

from __future__ import annotations

import argparse
import hashlib
import sys
import threading
import time
from dataclasses import dataclass
from typing import Any

from services.agent import client, drafts, evidence, prompt


@dataclass
class WorkerDeps:
    pool: Any
    source: evidence.TxSource
    transport: client.Transport
    prices: client.Prices
    cfg: client.AgentConfig


def sampled(case_id: int, rate: float) -> bool:
    """A stable, uniform decision per case: the same cases are in the sample on every run."""
    digest = hashlib.sha256(str(case_id).encode()).digest()
    return int.from_bytes(digest[:8], "big") / 2**64 < rate


def claim_job(conn: Any, worker_id: str) -> tuple[int, int] | None:
    """Claim the oldest available draft job, or None. Run inside a transaction."""
    row = conn.execute(
        "UPDATE case_jobs SET status = 'running', locked_by = %s, locked_at = now(), "
        "attempts = attempts + 1 "
        "WHERE job_id = (SELECT job_id FROM case_jobs WHERE status = 'queued' AND kind = 'draft' "
        "AND available_at <= now() ORDER BY job_id FOR UPDATE SKIP LOCKED LIMIT 1) "
        "RETURNING job_id, case_id",
        (worker_id,),
    ).fetchone()
    return None if row is None else (row[0], row[1])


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


def _process(deps: WorkerDeps, job_id: int, case_id: int) -> None:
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
    result = client.POLICIES[cfg.policy](deps.transport, ctx, deps.prices, cfg)  # the paid part
    with deps.pool.connection() as conn, conn.transaction():
        drafts.store_attempts(conn, case_id, cfg.prompt_version, result.attempts)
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


def work_once(deps: WorkerDeps, worker_id: str) -> bool:
    """Claim and handle one job. False when there was nothing to claim."""
    with deps.pool.connection() as conn, conn.transaction():
        job = claim_job(conn, worker_id)
        if job is None:
            return False
        job_id, case_id = job
        if not sampled(case_id, deps.cfg.sample_rate):
            conn.execute(
                "UPDATE case_jobs SET status = 'skipped', locked_by = NULL, locked_at = NULL "
                "WHERE job_id = %s",
                (job_id,),
            )
            return True
    try:
        _process(deps, job_id, case_id)
    except Exception as exc:  # noqa: BLE001 - any failure backs the job off, none is swallowed
        with deps.pool.connection() as conn, conn.transaction():
            fail_job(conn, job_id, case_id, f"{type(exc).__name__}: {exc}", deps.cfg)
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
    """
    if not deps.cfg.enabled:
        return {}
    n = n or deps.cfg.workers
    stop = stop or threading.Event()
    counts: dict[str, int] = {}
    lock = threading.Lock()
    with deps.pool.connection() as conn, conn.transaction():
        requeue_stale(conn, deps.cfg)

    def loop(worker_id: str) -> None:
        done = 0
        while not stop.is_set():
            if work_once(deps, worker_id):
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
    return {k: v for k, v in counts.items() if v}


def main(argv: list[str] | None = None) -> int:
    from services.common import db, settings

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--db", default=settings.DB_NAME, help="the case database (default: aml)")
    p.add_argument("--ds", default="hi_small", help="the lake dataset the evidence is read from")
    p.add_argument("--workers", type=int, default=None)
    p.add_argument("--follow", action="store_true", help="keep polling instead of draining")
    p.add_argument("--spend", action="store_true", help="allow calls to the real, paid API")
    args = p.parse_args(argv)
    cfg = client.AgentConfig.default()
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
        deps = WorkerDeps(pool, source, client.transport_from_env(), client.load_prices(), cfg)
        t0 = time.monotonic()
        counts = run_workers(deps, args.workers, follow=args.follow)
        print(f"handled {sum(counts.values())} job(s) in {time.monotonic() - t0:.1f}s: {counts}")
    finally:
        pool.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
