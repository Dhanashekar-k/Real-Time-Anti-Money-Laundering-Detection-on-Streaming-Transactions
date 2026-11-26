"""M06 §5: the draft worker against a real Postgres (scratch database) and a FAKE model.

What is pinned: a job is claimed by exactly one of several workers (FOR UPDATE SKIP LOCKED), the
case moves open -> drafting -> ready | needs_review, an exception backs the job off and fails it
after three attempts, a stale running job is requeued, a disabled agent claims nothing, and the
sample rate skips jobs without a call. No API call and no key: the transport is a fake.
"""

from __future__ import annotations

import threading
import time
from types import SimpleNamespace

import pytest
from psycopg.types.json import Jsonb

from services.agent import client, evidence, worker
from services.agent.models import CaseDraft, Finding

pytestmark = pytest.mark.integration

T0 = 1_662_598_800_000
HAIKU, SONNET = "claude-haiku-5-5", "claude-sonnet-5-5"


class ListSource:
    """A TxSource over rows: for case i the alerted tx i from the subject to its receiver."""

    def __init__(self, rows):
        self.rows = rows

    def neighbors(self, accounts, *, after_ts_ms, upto_ts_ms, max_tx_id):
        keep = set(accounts)
        return [
            evidence.RawTx(**r)
            for r in sorted(self.rows, key=lambda r: (r["event_ts_ms"], r["tx_id"]))
            if after_ts_ms < r["event_ts_ms"] <= upto_ts_ms
            and r["tx_id"] <= max_tx_id
            and (r["sender_key"] in keep or r["receiver_key"] in keep)
        ]


def seed(pool, n: int) -> tuple[list[int], ListSource]:
    rows, case_ids = [], []
    with pool.connection() as conn:
        for i in range(1, n + 1):
            subject, receiver = f"0210:S{i:04d}", f"0220:R{i:04d}"
            rows.append(
                {
                    "tx_id": i,
                    "event_ts_ms": T0 + i * 1000,
                    "sender_key": subject,
                    "receiver_key": receiver,
                    "amount_paid_usd_cents": 1000 + i,
                    "payment_currency": "USD",
                    "receiving_currency": "USD",
                    "payment_format": "WIRE",
                }  # fmt: skip
            )
            cid = conn.execute(
                "INSERT INTO cases (bank_id, subject_key, case_day, max_score) "
                "VALUES ('A', %s, DATE '2022-09-08', 0.9) RETURNING case_id",
                (subject,),
            ).fetchone()[0]
            conn.execute(
                "INSERT INTO alerts (tx_id, case_id, bank_id, sender_key, receiver_key, "
                "event_ts_ms, amount_paid_usd_cents, score, threshold, threshold_version, "
                "model_name, model_version, spec_version, feature_values, top_contribs, "
                "connector_ts_ms, features_ts_ms, scored_ts_ms, alert_ts_ms) "
                "VALUES (%s, %s, 'A', %s, %s, %s, %s, 0.9, 0.5, 'v', 'aml-xgb', '3', 1, "
                "'{}'::jsonb, %s, 1, 1, 1, 1)",
                (i, cid, subject, receiver, T0 + i * 1000, 1000 + i,
                 Jsonb([{"feature": "s_out_count_24h", "value": 1.0, "contribution": 0.2}])),
            )  # fmt: skip
            conn.execute("INSERT INTO case_jobs (case_id) VALUES (%s)", (cid,))
            case_ids.append(cid)
    return case_ids, ListSource(rows)


def good() -> str:
    return CaseDraft(
        summary="No typology is evident in the evidence shown.", pattern_type="NONE_EVIDENT",
        pattern_rationale="No structure.", findings=[], open_questions=[], evidence_limitations="-",
    ).model_dump_json()  # fmt: skip


def bad() -> str:
    return CaseDraft(
        summary="ACCT-1 sent funds onwards.", pattern_type="FAN_OUT", pattern_rationale="Pays.",
        findings=[
            Finding(
                statement="ACCT-1 paid ACCT-99.", tx_ids=[1], accounts=["ACCT-99"], amounts_usd=[]
            )
        ],
        open_questions=[], evidence_limitations="-",
    ).model_dump_json()  # fmt: skip


def reply(text, stop="end_turn"):
    usage = SimpleNamespace(
        input_tokens=900, output_tokens=120, cache_read_input_tokens=0,
        cache_creation_input_tokens=0, cache_creation=None,
    )  # fmt: skip
    return SimpleNamespace(
        content=[SimpleNamespace(type="text", text=text)],
        stop_reason=stop,
        usage=usage,
        _request_id="req",
    )


class FakeLLM:
    """Thread-safe; `script(request)` returns the reply or raises."""

    def __init__(self, script=None, delay=0.0):
        self.script = script or (lambda request: reply(good()))
        self.delay, self.requests, self.lock = delay, [], threading.Lock()

    def create(self, request):
        with self.lock:
            self.requests.append(request)
        time.sleep(self.delay)
        return self.script(request)


def raising(message):
    def script(request):
        raise RuntimeError(message)

    return script


def lock_job(pool, *, attempts, by, minutes, which=None):
    """Make a job look `running` since `minutes` ago (the oldest, the newest, or the only one)."""
    pick = f"WHERE job_id = (SELECT {which}(job_id) FROM case_jobs)" if which else ""
    q(
        pool,
        "UPDATE case_jobs SET status = 'running', attempts = %s, locked_by = %s, "
        "locked_at = now() - make_interval(mins => %s) " + pick + " RETURNING 1",
        attempts, by, minutes,
    )  # fmt: skip


def cfg(**over) -> client.AgentConfig:
    return client.AgentConfig.default().replace(enabled=True, **over)


def deps(pool, source, llm, config) -> worker.WorkerDeps:
    return worker.WorkerDeps(
        pool=pool, source=source, transport=llm, prices=client.load_prices(), cfg=config
    )


def q(pool, sql, *params):
    with pool.connection() as conn:
        return conn.execute(sql, params).fetchall()


# ---- claiming ----------------------------------------------------------------------------------


def test_four_workers_and_twenty_jobs_each_job_is_done_exactly_once(svc_pool):
    case_ids, source = seed(svc_pool, 20)
    llm = FakeLLM(delay=0.02)  # the overlap makes a double claim visible
    counts = worker.run_workers(deps(svc_pool, source, llm, cfg()), n=4)
    assert sum(counts.values()) == 20 and len(counts) <= 4
    assert q(svc_pool, "SELECT DISTINCT status, attempts FROM case_jobs") == [("done", 1)]
    assert len(llm.requests) == 20  # one model call per case, none repeated
    assert q(svc_pool, "SELECT count(*), count(DISTINCT case_id) FROM case_drafts") == [(20, 20)]
    assert q(svc_pool, "SELECT DISTINCT status FROM cases") == [("ready",)]


def test_a_job_is_claimed_by_exactly_one_of_two_concurrent_claimers(svc_pool):
    seed(svc_pool, 1)
    got, barrier = [], threading.Barrier(2)

    def claim(name):
        barrier.wait()
        with svc_pool.connection() as conn, conn.transaction():
            got.append(worker.claim_job(conn, name))

    threads = [threading.Thread(target=claim, args=(f"w{i}",)) for i in range(2)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert sorted(g is not None for g in got) == [False, True]
    assert q(svc_pool, "SELECT status, attempts, locked_by IS NOT NULL FROM case_jobs") == [
        ("running", 1, True)
    ]


def test_a_job_that_is_not_yet_available_is_not_claimed(svc_pool):
    seed(svc_pool, 1)
    q(svc_pool, "UPDATE case_jobs SET available_at = now() + interval '1 hour' RETURNING 1")
    with svc_pool.connection() as conn, conn.transaction():
        assert worker.claim_job(conn, "w") is None


# ---- statuses ----------------------------------------------------------------------------------


def test_the_case_is_drafting_while_the_model_is_called_then_ready(svc_pool):
    (case_id,), source = seed(svc_pool, 1)
    seen = []

    def script(request):
        seen.append(q(svc_pool, "SELECT status FROM cases WHERE case_id = %s", case_id))
        return reply(good())

    worker.run_workers(deps(svc_pool, source, FakeLLM(script), cfg()), n=1)
    assert seen == [[("drafting",)]]
    assert q(svc_pool, "SELECT status FROM cases") == [("ready",)]
    assert q(svc_pool, "SELECT action, actor FROM audit_log WHERE case_id = %s", case_id) == [
        ("draft_created", "system:agent")
    ]


def test_a_draft_the_validator_rejects_twice_leaves_the_case_needs_review_but_the_job_done(
    svc_pool,
):
    _, source = seed(svc_pool, 1)
    worker.run_workers(deps(svc_pool, source, FakeLLM(lambda r: reply(bad())), cfg()), n=1)
    assert q(svc_pool, "SELECT status FROM cases") == [("needs_review",)]
    assert q(svc_pool, "SELECT status FROM case_jobs") == [("done",)]
    assert q(svc_pool, "SELECT attempt, validator_status FROM case_drafts ORDER BY attempt") == [
        (1, "fail"),
        (2, "fail"),
    ]


def test_the_cascade_stores_both_attempts_with_their_models_and_the_case_is_ready(svc_pool):
    _, source = seed(svc_pool, 1)
    replies = iter([reply(bad()), reply(good())])
    llm = FakeLLM(lambda r: next(replies))
    worker.run_workers(deps(svc_pool, source, llm, cfg(policy="cascade")), n=1)
    assert q(svc_pool, "SELECT attempt, model, validator_status FROM case_drafts ORDER BY 1") == [
        (1, HAIKU, "fail"),
        (2, SONNET, "pass"),
    ]
    assert q(svc_pool, "SELECT status FROM cases") == [("ready",)]


def test_the_configured_policy_drafts_and_retries_on_sonnet(svc_pool):
    _, source = seed(svc_pool, 1)
    replies = iter([reply(bad()), reply(good())])
    worker.run_workers(deps(svc_pool, source, FakeLLM(lambda r: next(replies)), cfg()), n=1)
    assert q(svc_pool, "SELECT attempt, model, validator_status FROM case_drafts ORDER BY 1") == [
        (1, SONNET, "fail"),
        (2, SONNET, "pass"),
    ]


def test_a_refusal_is_needs_review_with_its_stop_reason_and_one_call(svc_pool):
    _, source = seed(svc_pool, 1)
    llm = FakeLLM(lambda r: reply("", stop="refusal"))
    worker.run_workers(deps(svc_pool, source, llm, cfg()), n=1)
    assert len(llm.requests) == 1
    assert q(svc_pool, "SELECT validator_status, stop_reason FROM case_drafts") == [
        ("error", "refusal")
    ]
    assert q(svc_pool, "SELECT status FROM cases") == [("needs_review",)]


# ---- failures: backoff, three attempts, the reaper ----------------------------------------------


def test_an_exception_requeues_the_job_with_a_backoff_and_it_is_not_claimable_meanwhile(svc_pool):
    _, source = seed(svc_pool, 1)

    d = deps(svc_pool, source, FakeLLM(raising("the API is down")), cfg(backoff_base_s=60))
    assert worker.work_once(d, "w1") is True
    status, attempts, err, wait_s, locked = q(
        svc_pool,
        "SELECT status, attempts, last_error, extract(epoch FROM available_at - now()), "
        "locked_by FROM case_jobs",
    )[0]
    assert (status, attempts, locked) == ("queued", 1, None)
    assert "the API is down" in err and 50 < float(wait_s) <= 60
    assert worker.work_once(d, "w1") is False  # backing off: nothing to claim
    assert q(svc_pool, "SELECT status FROM cases") == [("drafting",)]  # a draft is pending


def test_the_backoff_doubles_with_each_attempt(svc_pool):
    _, source = seed(svc_pool, 1)
    d = deps(
        svc_pool,
        source,
        FakeLLM(raising("x")),
        cfg(backoff_base_s=60),
    )
    waits = []
    for _ in range(2):
        q(svc_pool, "UPDATE case_jobs SET available_at = now() RETURNING 1")
        worker.work_once(d, "w")
        waits.append(
            float(
                q(svc_pool, "SELECT extract(epoch FROM available_at - now()) FROM case_jobs")[0][0]
            )
        )
    assert 50 < waits[0] <= 60 and 110 < waits[1] <= 120


def test_the_job_fails_after_three_attempts_and_the_case_goes_to_review(svc_pool):
    _, source = seed(svc_pool, 1)
    llm = FakeLLM(raising("still down"))
    worker.run_workers(deps(svc_pool, source, llm, cfg(backoff_base_s=0)), n=1)
    assert len(llm.requests) == 3
    assert q(svc_pool, "SELECT status, attempts FROM case_jobs") == [("failed", 3)]
    assert q(svc_pool, "SELECT status FROM cases") == [("needs_review",)]
    assert "still down" in q(svc_pool, "SELECT last_error FROM case_jobs")[0][0]
    assert q(svc_pool, "SELECT action FROM audit_log") == [("draft_needs_review",)]


def test_the_reaper_requeues_a_stale_running_job_and_leaves_a_fresh_one(svc_pool):
    seed(svc_pool, 2)
    lock_job(svc_pool, attempts=1, by="dead", minutes=10, which="min")
    lock_job(svc_pool, attempts=1, by="live", minutes=1, which="max")
    with svc_pool.connection() as conn, conn.transaction():
        n = worker.requeue_stale(conn, cfg())
    assert n == 1
    assert q(svc_pool, "SELECT status, locked_by FROM case_jobs ORDER BY job_id") == [
        ("queued", None),
        ("running", "live"),
    ]


def test_a_stale_job_out_of_attempts_is_failed_and_its_case_needs_review(svc_pool):
    (case_id,), _ = seed(svc_pool, 1)
    lock_job(svc_pool, attempts=3, by="dead", minutes=10, which=None)
    with svc_pool.connection() as conn, conn.transaction():
        worker.requeue_stale(conn, cfg())
    assert q(svc_pool, "SELECT status FROM case_jobs") == [("failed",)]
    assert q(svc_pool, "SELECT status FROM cases WHERE case_id = %s", case_id) == [
        ("needs_review",)
    ]


# ---- the lease: a job belongs to one claim (M06 review) -----------------------------------------


def reclaimed_by_another(pool):
    """What a reaper followed by another process's claim leaves behind."""
    q(pool, "UPDATE case_jobs SET attempts = attempts + 1, locked_by = 'other' RETURNING 1")


@pytest.mark.parametrize("outcome", ["reply", "raise"])
def test_a_claim_that_lost_its_job_writes_no_result_over_the_new_one(svc_pool, outcome):
    _, source = seed(svc_pool, 1)

    def script(request):
        reclaimed_by_another(svc_pool)
        if outcome == "raise":
            raise RuntimeError("late failure")
        return reply(good())

    worker.work_once(deps(svc_pool, source, FakeLLM(script), cfg()), "agent-0")
    assert q(svc_pool, "SELECT status, locked_by, attempts FROM case_jobs") == [
        ("running", "other", 2)
    ]
    assert q(svc_pool, "SELECT status FROM cases") == [("drafting",)]
    assert q(svc_pool, "SELECT count(*) FROM audit_log") == [(0,)]
    # a call that returned was paid for: its row (and cost) is kept even so
    assert q(svc_pool, "SELECT count(*) FROM case_drafts") == [(1 if outcome == "reply" else 0,)]


def test_a_job_whose_call_outlasts_the_stale_limit_is_kept_by_its_live_worker(svc_pool):
    _, source = seed(svc_pool, 1)
    reaped = []

    def script(request):
        time.sleep(2.5)
        with svc_pool.connection() as conn, conn.transaction():
            reaped.append(worker.requeue_stale(conn, cfg(stale_after_s=1)))
        return reply(good())

    worker.work_once(deps(svc_pool, source, FakeLLM(script), cfg(stale_after_s=1)), "agent-0")
    assert reaped == [0]
    assert q(svc_pool, "SELECT status, attempts FROM case_jobs") == [("done", 1)]


def test_a_paid_attempt_is_stored_even_when_the_retry_raises(svc_pool):
    _, source = seed(svc_pool, 1)
    calls = []

    def script(request):
        calls.append(request)
        if len(calls) > 1:
            raise RuntimeError("the retry timed out")
        return reply(bad())

    worker.work_once(deps(svc_pool, source, FakeLLM(script), cfg()), "agent-0")
    assert q(svc_pool, "SELECT attempt, validator_status, cost_usd > 0 FROM case_drafts") == [
        (1, "fail", True)
    ]
    assert q(svc_pool, "SELECT status FROM case_jobs") == [("queued",)]


def test_follow_mode_reaps_a_job_that_goes_stale_after_the_start(svc_pool):
    _, source = seed(svc_pool, 1)
    q(svc_pool, "UPDATE case_jobs SET available_at = now() + interval '1 hour' RETURNING 1")
    stop = threading.Event()
    d = deps(svc_pool, source, FakeLLM(), cfg(stale_after_s=1))
    runner = threading.Thread(
        target=worker.run_workers, args=(d, 1), kwargs={"follow": True, "stop": stop, "idle_s": 0.1}
    )
    runner.start()
    try:
        time.sleep(0.3)  # the start-up reaper has run
        q(
            svc_pool,
            "UPDATE case_jobs SET status = 'running', attempts = 1, locked_by = 'dead', "
            "locked_at = now() - interval '10 minutes', available_at = now() RETURNING 1",
        )
        deadline = time.monotonic() + 10
        while q(svc_pool, "SELECT status FROM case_jobs") != [("done",)]:
            assert time.monotonic() < deadline, "the stale job was never taken back"
            time.sleep(0.1)
    finally:
        stop.set()
        runner.join(timeout=10)


def test_a_worker_that_cannot_record_a_failure_is_reported_not_lost(svc_pool, monkeypatch):
    _, source = seed(svc_pool, 1)

    def broken(*args, **kwargs):
        raise RuntimeError("the database went away")

    monkeypatch.setattr(worker, "fail_job", broken)
    with pytest.raises(worker.WorkerError, match="the database went away"):
        worker.run_workers(deps(svc_pool, source, FakeLLM(raising("x")), cfg()), n=1)


# ---- the switches ------------------------------------------------------------------------------


def test_a_disabled_agent_claims_nothing_and_calls_no_model(svc_pool):
    _, source = seed(svc_pool, 3)
    llm = FakeLLM()
    config = client.AgentConfig.default()  # enabled: false in config/agent.yaml
    assert config.enabled is False
    assert worker.run_workers(deps(svc_pool, source, llm, config), n=2) == {}
    assert llm.requests == []
    assert q(svc_pool, "SELECT DISTINCT status FROM case_jobs") == [("queued",)]


def test_the_sample_rate_skips_jobs_without_a_call_and_is_stable(svc_pool):
    ids = list(range(1, 201))
    kept = [i for i in ids if worker.sampled(i, 0.5)]
    assert 70 < len(kept) < 130 and kept == [i for i in ids if worker.sampled(i, 0.5)]
    assert all(worker.sampled(i, 1.0) for i in ids) and not any(worker.sampled(i, 0.0) for i in ids)
    _, source = seed(svc_pool, 6)
    llm = FakeLLM()
    worker.run_workers(deps(svc_pool, source, llm, cfg(sample_rate=0.0)), n=2)
    assert llm.requests == []
    assert q(svc_pool, "SELECT DISTINCT status FROM case_jobs") == [("skipped",)]
    assert q(svc_pool, "SELECT DISTINCT status FROM cases") == [("open",)]
