"""M06 step 9 glue: offline scores -> the alert service's own insert path -> alerts and cases.

A tiny real booster and synthetic feature rows; the scratch database of conftest. What is checked
is the plumbing the real run uses: the alerts in Postgres are exactly the transactions an
independent `booster.predict` puts at or above their bank's threshold, with the stored vector, and
no latency is invented for rows that were never replayed.
"""

from __future__ import annotations

import numpy as np
import pytest
import xgboost as xgb

from eval import m06_populate_cases as pop
from services.common.thresholds import Threshold
from services.scorer import core

pytestmark = pytest.mark.integration

NAMES = ["f0", "f1", "f2"]
DAY1_MS = 1_662_508_800_000  # 2022-09-07 00:00 UTC
THR = {"A": Threshold(0.5, "t-v3-f1", "3"), "B": Threshold(0.6, "t-v3-f1", "3")}


def bundle() -> core.ModelBundle:
    rng = np.random.default_rng(1)
    x = rng.normal(size=(300, 3)).astype(np.float32)
    y = (x[:, 0] + 0.5 * x[:, 1] > 0).astype(int)
    b = xgb.train(
        {"objective": "binary:logistic", "max_depth": 2},
        xgb.DMatrix(x, label=y, feature_names=NAMES),
        4,
    )
    return core.ModelBundle(b, "aml-xgb", "3", 1, NAMES, best_iteration=3)


def rows(n: int = 120) -> list[dict]:
    rng = np.random.default_rng(2)
    x = rng.normal(size=(n, 3))
    out = []
    for i in range(n):
        bank = "A" if i % 2 == 0 else "B"
        out.append(
            {
                "tx_id": 1000 + i,
                "bank_id": bank,
                "event_ts_ms": DAY1_MS + i * 60_000,
                "sender_key": f"0210:S{i % 7}",  # 7 senders: several alerts share a case
                "receiver_key": f"0220:R{i}",
                "amount_paid_usd_cents": 5000 + i,
                "spec_version": 1,
                "values": [float(v) for v in x[i]],
                "replay_emit_ts_ms": 1,  # the populate step must blank this
                "connector_ts_ms": 2,
                "features_ts_ms": 3,
            }
        )
    return out


def test_the_alerts_are_exactly_the_independent_offline_set_with_their_stored_vectors(svc_pool):
    b, data = bundle(), rows()
    for r in data:
        r["replay_emit_ts_ms"] = None  # what the real run does before scoring
    offline = pop.offline_alert_ids(b, data, {k: v.value for k, v in THR.items()})
    assert 0 < len(offline) < len(data)  # a non-trivial split, or the test says nothing

    result = pop.populate_chunk(svc_pool, b, data, THR, now_ms=1_700_000_000_000)
    with svc_pool.connection() as conn:
        db_ids = sorted(r[0] for r in conn.execute("SELECT tx_id FROM alerts").fetchall())
        n_cases = conn.execute("SELECT count(*) FROM cases").fetchone()[0]
        n_jobs = conn.execute("SELECT count(*) FROM case_jobs").fetchone()[0]
        with_latency = conn.execute(
            "SELECT count(*) FROM alerts WHERE latency_ms IS NOT NULL"
        ).fetchone()[0]
        short_vectors = conn.execute(
            "SELECT count(*) FROM alerts "
            "WHERE (SELECT count(*) FROM jsonb_object_keys(feature_values)) <> %s",
            (len(NAMES),),
        ).fetchone()[0]
    assert db_ids == sorted(offline)
    assert result.alerts_created == len(offline) and result.duplicates_suppressed == 0
    assert n_cases == n_jobs
    assert 0 < n_cases < len(offline)  # senders repeat: fewer cases than alerts
    assert with_latency == 0  # no replay timestamp -> no invented latency
    assert short_vectors == 0  # every alert stores its whole vector


def test_running_the_same_rows_twice_adds_nothing(svc_pool):
    b, data = bundle(), rows()
    for r in data:
        r["replay_emit_ts_ms"] = None
    pop.populate_chunk(svc_pool, b, data, THR, now_ms=1)
    again = pop.populate_chunk(svc_pool, b, data, THR, now_ms=2)
    assert again.alerts_created == 0 and again.duplicates_suppressed > 0
