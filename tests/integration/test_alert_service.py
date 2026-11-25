"""The alert service against a real Postgres (M05 step 2): idempotent, one case per sender and day.

No Kafka: the service loop takes a consumer object, and `FakeConsumer` below has the two properties
the tests need: messages are re-delivered from the last COMMITTED position after a restart, and
`commit` is what advances it. What is real here is the database: the unique key, the upsert, the
transaction and the grants of `aml_service`.
"""

from datetime import UTC, datetime

import pytest

from services.alerts import core, loop
from services.common.thresholds import Threshold

pytestmark = pytest.mark.integration

NAMES = ["f0", "f1", "f2"]
THR = {"A": Threshold(0.5, "v1", "3"), "B": Threshold(0.7, "v1", "3")}  # tuned for model 3
THR_V3 = {"A": Threshold(0.5, "hi_small-v3-f1", "3"), "B": Threshold(0.7, "hi_small-v3-f1", "3")}
DAY1_MS = 1_661_990_400_000  # 2022-09-01T00:00:00Z


def score(i: int, *, bank="A", sender=None, day=0, value=0.9, cand=True, emit=True) -> dict:
    return {
        "tx_id": i,
        "bank_id": bank,
        "event_ts_ms": DAY1_MS + day * 86_400_000 + i * 1000,
        "sender_key": sender or f"{bank}:S{i}",
        "receiver_key": f"{bank}:R{i}",
        "amount_paid_usd_cents": 1000 + i,
        "score": value,
        "model_name": "aml-xgb",
        "model_version": "3",
        "spec_version": 1,
        "is_candidate": cand,
        "values": [1.0, None, 3.0] if cand else [],
        "top_contribs": [{"feature": "f0", "value": 1.0, "contribution": 0.4}] if cand else [],
        "replay_emit_ts_ms": 1_700_000_000_000 if emit else None,
        "connector_ts_ms": 1_700_000_000_100,
        "features_ts_ms": 1_700_000_000_200,
        "scored_ts_ms": 1_700_000_000_300,
    }


def one(pool, query, *params):
    with pool.connection() as c:
        return c.execute(query, params).fetchone()[0]


def run(pool, scores, now_ms=1_700_000_000_900, thr=THR, **kw):
    with pool.connection() as conn, conn.transaction():
        return core.process_batch(conn, scores, thr, {1: NAMES}, now_ms, **kw)


class Msg:
    def __init__(self, offset, value):
        self._o, self._v = offset, value

    def value(self):
        return self._v

    def error(self):
        return None

    def partition(self):
        return 0

    def offset(self):
        return self._o


class FakeConsumer:
    def __init__(self, values):
        self.log = [Msg(i, v) for i, v in enumerate(values)]
        self.pos = 0
        self.committed = 0
        self.commits = 0

    def consume(self, n, timeout):
        out = self.log[self.pos : self.pos + n]
        self.pos += len(out)
        return out

    def commit(self, asynchronous=False):
        self.committed = self.pos
        self.commits += 1

    def restart(self):
        self.pos = self.committed  # what Kafka does with an uncommitted offset


def test_alert_idempotency(svc_pool):
    scores = [score(i) for i in range(1, 1001)]
    first = run(svc_pool, scores)
    second = run(svc_pool, scores)
    assert (first.alerts_created, first.duplicates_suppressed) == (1000, 0)
    assert (second.alerts_created, second.duplicates_suppressed) == (0, 1000)
    assert one(svc_pool, "SELECT count(*) FROM alerts") == 1000
    assert one(svc_pool, "SELECT count(*) FROM cases") == 1000  # 1000 different senders
    assert one(svc_pool, "SELECT count(*) FROM case_jobs") == 1000
    # a suppressed duplicate leaves no trace: one audit row per alert, not per delivery
    assert one(svc_pool, "SELECT count(*) FROM audit_log") == 1000


def test_case_grouping(svc_pool):
    run(
        svc_pool,
        [
            score(1, sender="A:X", value=0.6),
            score(2, sender="A:X", value=0.95),
            score(3, sender="A:X", value=0.7),
        ],
    )
    assert one(svc_pool, "SELECT count(*) FROM cases") == 1
    assert one(svc_pool, "SELECT count(*) FROM case_jobs") == 1
    assert one(svc_pool, "SELECT count(*) FROM alerts WHERE case_id IS NOT NULL") == 3
    assert one(svc_pool, "SELECT max_score FROM cases") == 0.95
    # same sender, next UTC day -> a second case; another sender the same day -> a third
    res = run(svc_pool, [score(4, sender="A:X", day=1), score(5, sender="A:Y")])
    assert res.cases_created == 2
    assert one(svc_pool, "SELECT count(*) FROM cases") == 3
    assert one(svc_pool, "SELECT count(*) FROM case_jobs") == 3


def test_a_later_alert_of_a_known_case_does_not_lower_its_max_or_make_a_new_job(svc_pool):
    run(svc_pool, [score(1, sender="A:X", value=0.99)])
    res = run(svc_pool, [score(2, sender="A:X", value=0.6)])
    assert res.cases_created == 0
    assert one(svc_pool, "SELECT max_score FROM cases") == 0.99
    assert one(svc_pool, "SELECT count(*) FROM case_jobs") == 1


def test_the_alert_row_records_what_the_model_saw_and_the_threshold_used(svc_pool):
    run(svc_pool, [score(7, bank="B", value=0.8)], now_ms=1_700_000_000_900)
    with svc_pool.connection() as c:
        r = c.execute(
            "SELECT threshold, threshold_version, model_version, spec_version, feature_values, "
            "top_contribs, latency_ms, alert_ts_ms, bank_id FROM alerts WHERE tx_id = 7"
        ).fetchone()
    assert r[0] == 0.7 and r[1] == "v1" and r[2] == "3" and r[3] == 1
    assert r[4] == {"f0": 1.0, "f1": None, "f2": 3.0}
    assert r[5][0]["feature"] == "f0"
    assert r[6] == 900 and r[7] == 1_700_000_000_900 and r[8] == "B"


def test_a_score_below_its_banks_own_threshold_is_not_an_alert(svc_pool):
    res = run(svc_pool, [score(1, bank="B", value=0.6), score(2, bank="A", value=0.6)])
    assert res.alerts_created == 1 and res.below_threshold == 1
    assert one(svc_pool, "SELECT bank_id FROM alerts") == "A"


def test_a_bank_without_a_threshold_is_counted_and_never_alerted_or_guessed(svc_pool):
    res = run(svc_pool, [score(1, bank="Z", value=0.99)])
    assert res.alerts_created == 0 and res.no_threshold == 1


def test_a_missing_replay_timestamp_gives_a_null_latency_not_a_wrong_one(svc_pool):
    run(svc_pool, [score(1, emit=False)])
    assert one(svc_pool, "SELECT latency_ms FROM alerts") is None


def test_an_alert_whose_score_was_not_marked_candidate_is_kept_and_counted(svc_pool):
    """The scorer's minimum threshold lagged the alert service's: no features exist for the row."""
    res = run(svc_pool, [score(1, value=0.9, cand=False)])
    assert res.alerts_created == 1 and res.candidate_gap == 1
    assert one(svc_pool, "SELECT feature_values FROM alerts") == {}


def test_the_same_tx_twice_in_one_batch_is_one_alert_and_one_suppressed(svc_pool):
    res = run(svc_pool, [score(1), score(1)])
    assert (res.alerts_created, res.duplicates_suppressed) == (1, 1)


def test_crash_between_commit_and_offset(svc_pool):
    """The DB commit happens and the process dies before the offset commit; after a restart the
    batch is read again, the unique key absorbs it, and nothing is lost or duplicated."""
    scores = [score(i) for i in range(1, 101)]
    consumer = FakeConsumer(scores)
    state = loop.ServiceState(THR, {1: NAMES})

    def die():
        raise RuntimeError("killed between the DB commit and the offset commit")

    with pytest.raises(RuntimeError, match="killed"):
        loop.run_once(consumer, svc_pool, state, decode=lambda v: v, after_db_commit=die)
    assert one(svc_pool, "SELECT count(*) FROM alerts") == 100  # the DB commit happened
    assert consumer.committed == 0  # the offset did not
    consumer.restart()
    res = loop.run_once(consumer, svc_pool, state, decode=lambda v: v)
    assert (res.alerts_created, res.duplicates_suppressed) == (0, 100)
    assert consumer.committed == 100
    assert one(svc_pool, "SELECT count(*) FROM alerts") == 100
    assert one(svc_pool, "SELECT count(DISTINCT tx_id) FROM alerts") == 100
    assert one(svc_pool, "SELECT count(*) FROM audit_log") == 100


def test_a_failure_inside_the_transaction_rolls_everything_back_and_nothing_is_committed(svc_pool):
    scores = [score(i) for i in range(1, 11)]
    scores[7]["amount_paid_usd_cents"] = None  # violates NOT NULL on the 8th row
    consumer = FakeConsumer(scores)
    state = loop.ServiceState(THR, {1: NAMES})
    with pytest.raises(Exception):  # noqa: B017 - psycopg's NotNullViolation
        loop.run_once(consumer, svc_pool, state, decode=lambda v: v)
    assert one(svc_pool, "SELECT count(*) FROM alerts") == 0  # the first seven rolled back
    assert one(svc_pool, "SELECT count(*) FROM cases") == 0
    assert consumer.committed == 0


def test_offsets_are_committed_only_after_the_database_commit(svc_pool):
    consumer = FakeConsumer([score(i) for i in range(1, 6)])
    seen = {}

    def peek():
        seen["alerts_visible"] = one(svc_pool, "SELECT count(*) FROM alerts")
        seen["offset_committed"] = consumer.commits

    loop.run_once(
        consumer, svc_pool, loop.ServiceState(THR, {1: NAMES}),
        decode=lambda v: v, after_db_commit=peek,
    )  # fmt: skip
    assert seen == {"alerts_visible": 5, "offset_committed": 0}
    assert consumer.commits == 1


def test_an_empty_poll_commits_nothing(svc_pool):
    consumer = FakeConsumer([])
    res = loop.run_once(consumer, svc_pool, loop.ServiceState(THR, {1: NAMES}), decode=lambda v: v)
    assert res is None and consumer.commits == 0


def test_the_case_day_is_the_utc_day_of_event_time(svc_pool):
    just_before = DAY1_MS + 86_400_000 - 1  # 2022-09-01T23:59:59.999Z
    s1, s2 = score(1, sender="A:X"), score(2, sender="A:X")
    s1["event_ts_ms"], s2["event_ts_ms"] = just_before, just_before + 1
    run(svc_pool, [s1, s2])
    days = {r[0] for r in svc_pool.connection().__enter__().execute("SELECT case_day FROM cases")}
    assert days == {
        datetime.fromtimestamp(just_before / 1000, UTC).date(),
        datetime.fromtimestamp((just_before + 1) / 1000, UTC).date(),
    }


def test_a_score_of_another_model_than_the_threshold_was_tuned_for_stops_the_batch(svc_pool):
    """Review finding: v4 scores must not be judged by v3's thresholds, and must not be skipped
    either (skipping commits the offsets past them: an alert that never exists). The batch is
    rolled back and the error names the transaction."""
    mine, other = score(1), {**score(2), "model_version": "4"}
    with pytest.raises(core.ThresholdModelMismatch, match="tx 2"):
        run(svc_pool, [mine, other], thr=THR_V3)
    assert one(svc_pool, "SELECT count(*) FROM alerts") == 0  # nothing of the batch survived


def test_a_below_threshold_score_of_another_model_is_a_mismatch_too(svc_pool):
    low = {**score(2), "model_version": "4", "score": 0.0001}
    with pytest.raises(core.ThresholdModelMismatch):
        run(svc_pool, [low], thr=THR_V3)


def test_the_mismatch_can_be_allowed_explicitly_and_the_audit_row_says_so(svc_pool):
    other = {**score(2), "model_version": "1"}
    res = run(svc_pool, [other], thr=THR_V3, allow_model_mismatch=True)
    assert res.alerts_created == 1 and res.threshold_model_mismatch == 1
    payload = one(svc_pool, "SELECT payload FROM audit_log")
    assert payload["model_version"] == "1" and payload["threshold_model_version"] == "3"


def test_the_check_uses_the_threshold_models_column_not_its_version_string(svc_pool):
    """A version string with no model in it (an approval id) does not switch the check off."""
    thr = {"A": Threshold(0.5, "approval-17", "3"), "B": Threshold(0.7, "approval-17", "3")}
    assert run(svc_pool, [score(1)], thr=thr).alerts_created == 1
    with pytest.raises(core.ThresholdModelMismatch):
        run(svc_pool, [{**score(2), "model_version": "9"}], thr=thr)


def test_a_threshold_cannot_be_built_without_a_model():
    with pytest.raises(TypeError):
        Threshold(0.5, "v1")  # type: ignore[call-arg]


def test_the_batch_is_processed_in_case_order_so_two_consumers_cannot_deadlock(svc_pool):
    """Sorted by (bank, sender, day, tx_id): the order cases are first touched in is fixed."""
    scores = [score(5, sender="A:Z"), score(2, sender="A:B"), score(9, sender="A:M")]
    run(svc_pool, scores)
    order = [r[0] for r in svc_pool.connection().__enter__().execute(
        "SELECT subject_key FROM cases ORDER BY case_id").fetchall()]  # fmt: skip
    assert order == ["A:B", "A:M", "A:Z"]


def test_an_errored_message_stops_the_service_instead_of_being_skipped(svc_pool):
    class Err(Msg):
        def error(self):
            return type("E", (), {"code": lambda self: -1, "__str__": lambda self: "broker down"})()

    consumer = FakeConsumer([score(1)])
    consumer.log = [Err(0, score(1))]
    with pytest.raises(RuntimeError, match="broker down"):
        loop.run_once(consumer, svc_pool, loop.ServiceState(THR, {1: NAMES}), decode=lambda v: v)
    assert consumer.committed == 0


def test_the_batch_reports_how_long_the_database_work_took(svc_pool):
    consumer = FakeConsumer([score(i) for i in range(1, 51)])
    res = loop.run_once(consumer, svc_pool, loop.ServiceState(THR, {1: NAMES}), decode=lambda v: v)
    assert res.db_seconds > 0
