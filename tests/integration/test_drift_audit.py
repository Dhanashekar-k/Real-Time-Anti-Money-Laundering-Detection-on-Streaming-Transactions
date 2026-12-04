"""The drift monitor's audit row against a real Postgres (M08 v2): one per bank and day."""

import pytest

from services.drift import main as drift_main

pytestmark = pytest.mark.integration

REPORT = {"score_psi": 0.4, "features_over_act": 5, "alerts": 300, "alerts_baseline": 117.0}


def rows(pool):
    with pool.connection() as c:
        return c.execute(
            "SELECT actor, action, bank_id, payload FROM audit_log WHERE action = 'drift_alert' "
            "ORDER BY audit_id"
        ).fetchall()


def test_a_drift_alert_writes_one_audit_row_per_bank_and_day(svc_pool):
    assert drift_main.audit_drift(svc_pool, "2022-09-09", "A", ["score_psi 0.4 > 0.25"], REPORT)
    assert not drift_main.audit_drift(svc_pool, "2022-09-09", "A", ["again"], REPORT)  # repeat
    assert drift_main.audit_drift(svc_pool, "2022-09-09", "B", ["x"], REPORT)  # other bank
    assert drift_main.audit_drift(svc_pool, "2022-09-10", "A", ["x"], REPORT)  # other day
    got = rows(svc_pool)
    assert len(got) == 3
    actor, action, bank, payload = got[0]
    assert (actor, action, bank) == ("system:drift", "drift_alert", "A")
    assert payload["day"] == "2022-09-09" and payload["no_automatic_retrain"] is True
    assert payload["reasons"] == ["score_psi 0.4 > 0.25"]
