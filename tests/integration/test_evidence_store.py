"""M06 §1: evidence stored in `case_evidence` and the real Iceberg day loader (`make up`, the SSD).

The Postgres tests use the scratch database of conftest (never the live `aml`). The lake test is
read-only and asks only for the evidence columns of one validation-period day.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

import psycopg
import pyarrow as pa
import pytest
from psycopg.types.json import Jsonb

from services.agent import evidence

pytestmark = pytest.mark.integration

DAY = 86_400_000
T0 = 1662598800000  # 2022-09-08 01:00 UTC
SUBJ, CP, X1 = "0210:S0001", "0220:C0001", "0210:X0001"
_INT = {"tx_id", "event_ts_ms", "amount_paid_usd_cents"}
ADMIN_PW = os.environ.get("AML_PG_PASSWORD", "postgres")  # local-dev default of the compose file


def admin(dbname: str) -> psycopg.Connection:
    return psycopg.connect(
        host="localhost", port=5432, dbname=dbname, user="postgres", password=ADMIN_PW,
        autocommit=True,
    )  # fmt: skip


def _row(tx_id, ts, sender, receiver, cents=1000):
    return {
        "tx_id": tx_id, "event_ts_ms": ts, "sender_key": sender, "receiver_key": receiver,
        "amount_paid_usd_cents": cents, "payment_currency": "USD",
        "receiving_currency": "USD", "payment_format": "WIRE",
    }  # fmt: skip


ROWS = [_row(1, T0 - 3_600_000, X1, SUBJ), _row(2, T0, SUBJ, CP, 12_345)]


def _loader(day_start_ms: int) -> pa.Table:
    day = [r for r in ROWS if day_start_ms <= r["event_ts_ms"] < day_start_ms + DAY]
    schema = pa.schema(
        [(c, pa.int64() if c in _INT else pa.string()) for c in evidence.EVIDENCE_COLUMNS]
    )
    return pa.table({c: [r[c] for r in day] for c in evidence.EVIDENCE_COLUMNS}, schema=schema)


def _seed_case(scratch_db: str) -> int:
    values = {f"s_{n}": 1.0 for n in evidence.PROFILE_FEATURES} | {
        f"r_{n}": 2.0 for n in evidence.PROFILE_FEATURES
    }
    with admin(scratch_db) as conn:
        case_id = conn.execute(
            "INSERT INTO cases (bank_id, subject_key, case_day, max_score) "
            "VALUES ('A', %s, DATE '2022-09-08', 0.9) RETURNING case_id",
            (SUBJ,),
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO alerts (tx_id, case_id, bank_id, sender_key, receiver_key, event_ts_ms, "
            "amount_paid_usd_cents, score, threshold, threshold_version, model_name, "
            "model_version, spec_version, feature_values, top_contribs, connector_ts_ms, "
            "features_ts_ms, scored_ts_ms, alert_ts_ms) "
            "VALUES (2, %s, 'A', %s, %s, %s, 12345, 0.9, 0.5, 'v', 'aml-xgb', '3', 1, %s, "
            "'[]'::jsonb, 1, 1, 1, 1)",
            (case_id, SUBJ, CP, T0, Jsonb(values)),
        )
    return case_id


def test_the_case_input_is_read_back_with_its_alerts_and_stored_vectors(svc_pool, scratch_db):
    case_id = _seed_case(scratch_db)
    with svc_pool.connection() as conn:
        case = evidence.load_case_input(conn, case_id)
    assert (case.case_id, case.bank_id, case.subject_key) == (case_id, "A", SUBJ)
    (alert,) = case.alerts
    assert (alert.tx_id, alert.receiver_key, alert.event_ts_ms) == (2, CP, T0)
    assert alert.feature_values[f"s_{evidence.PROFILE_FEATURES[0]}"] == 1.0


def test_the_aliased_evidence_and_its_map_are_stored_once_and_rebuilt_in_place(
    svc_pool, scratch_db
):
    case_id = _seed_case(scratch_db)
    source = evidence.ArrowTxSource(_loader)
    with svc_pool.connection() as conn:
        first = evidence.build_case_evidence(conn, case_id, source)
        second = evidence.build_case_evidence(conn, case_id, source)
        rows = conn.execute(
            "SELECT as_of_tx_id, as_of_ts_ms, evidence FROM case_evidence WHERE case_id = %s",
            (case_id,),
        ).fetchall()
        loaded, amap = evidence.load_evidence(conn, case_id)
    assert first == second == loaded
    assert len(rows) == 1 and rows[0][0] == 2 and rows[0][1] == T0
    doc = rows[0][2]
    assert set(doc) == {"nodes", "edges", "truncated", "total_edges", "alias_map"}
    # real ids appear in the alias map and nowhere else of the stored document
    rest = json.dumps({k: v for k, v in doc.items() if k != "alias_map"})
    for real in (SUBJ, CP, X1, "S0001", "C0001", "X0001", "0220"):
        assert real not in rest
        assert real in json.dumps(doc["alias_map"])
    assert amap.account(SUBJ) == "ACCT-1"


@pytest.mark.skipif(
    not Path(os.environ.get("AML_DATA_ROOT", "/Volumes/Shekar_ssd/project_2")).exists(),
    reason="the SSD with the lake is not mounted",
)
def test_the_real_day_loader_returns_only_the_evidence_columns_and_the_days_rows():
    import duckdb

    table = evidence.open_lake_table("hi_small")
    loader = evidence.IcebergDayLoader(table)
    day_start = 1662508800000  # 2022-09-07 00:00 UTC, inside the validation period
    got = loader(day_start)
    assert got.column_names == list(evidence.EVIDENCE_COLUMNS)
    root = os.environ.get("AML_DATA_ROOT", "/Volumes/Shekar_ssd/project_2")
    glob = f"{root}/warehouse/aml_hi_small/raw_transactions/data/*/[0-9]*.parquet"
    (want,) = (
        duckdb.connect()
        .execute(
            f"SELECT count(*) FROM read_parquet('{glob}') "
            f"WHERE event_ts_ms >= {day_start} AND event_ts_ms < {day_start + DAY}"
        )
        .fetchone()
    )
    assert got.num_rows == want > 0
