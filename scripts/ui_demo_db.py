"""Create (or drop) the scratch database `aml_ui_demo` for trying the review UI by hand.

    uv run python scripts/ui_demo_db.py create    # drop if present, apply schemas, seed
    uv run python scripts/ui_demo_db.py drop
    uv run python -m services.api.main --db aml_ui_demo --port 8000      # then: make ui

Tenant `R1` (the study reviewer name) gets three cases: position 1 is a practice case shown in
baseline, positions 2 and 3 are shown assisted. The synthetic evidence here is made up for the
layout; it is not a measurement and not from the dataset. Needs `make up` (local Postgres).
"""

from __future__ import annotations

import os
import sys
from datetime import date
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

NAME = "aml_ui_demo"
CONTRACTS = Path(__file__).resolve().parents[1] / "contracts"
PW = os.environ.get("AML_PG_PASSWORD", "postgres")  # local-dev default of the compose file
REVIEWER = "R1"
DAY = date(2022, 9, 9)
T0 = 1_662_700_000_000


def admin(dbname: str) -> psycopg.Connection:
    return psycopg.connect(
        host="localhost", port=5432, dbname=dbname, user="postgres", password=PW, autocommit=True
    )


def drop() -> None:
    with admin("postgres") as conn:
        conn.execute(
            sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(NAME))
        )


def evidence(base: int, subject_key: str) -> tuple[dict, list[int]]:
    """A subject with 4 first-hop and 3 second-hop accounts; every first edge is alerted."""
    nodes = [{"account": "ACCT-1", "bank": "BANK-1", "hop": 0, "profile": {"kind": "demo"}}]
    nodes += [
        {"account": f"ACCT-{i}", "bank": "BANK-1", "hop": 1, "profile": None} for i in range(2, 6)
    ]
    nodes += [
        {"account": f"ACCT-{i}", "bank": "BANK-2", "hop": 2, "profile": None} for i in range(6, 9)
    ]
    edges, tx = [], base
    links = [
        (1, 2, 9_500_00),
        (1, 3, 9_400_00),
        (1, 4, 9_600_00),
        (1, 5, 120_00),
        (2, 6, 4_800_00),
        (3, 7, 9_000_000_00),
        (4, 8, 55_00),
        (5, 1, 15_00),
        (1, 2, 80_00),
    ]
    for k, (s, r, cents) in enumerate(links):
        edges.append(
            {
                "tx_id": tx,
                "event_ts_ms": T0 + k * 3_600_000,
                "sender": f"ACCT-{s}",
                "receiver": f"ACCT-{r}",
                "amount_usd_cents": cents,
                "payment_currency": "USD",
                "receiving_currency": "EUR" if r == 7 else "USD",
                "payment_format": ("ACH", "Wire", "Cheque")[k % 3],
                "alerted": k == 0,
            }
        )
        tx += 1
    doc = {
        "nodes": nodes,
        "edges": edges,
        "truncated": False,
        "total_edges": len(edges),
        "alias_map": {
            "accounts": {subject_key: "ACCT-1", "A:r": "ACCT-2"},
            "banks": {"10": "BANK-1"},
        },
    }
    return doc, [e["tx_id"] for e in edges]


def draft(tx_ids: list[int]) -> dict:
    return {
        "summary": "ACCT-1 sent three near-identical payments just under 10,000 USD within hours.",
        "pattern_type": "FAN_OUT",
        "pattern_rationale": "One sender, several receivers, similar amounts, short window.",
        "findings": [
            {
                "statement": "Three payments of about 9,500 USD left ACCT-1 in three hours.",
                "tx_ids": tx_ids[:3],
                "accounts": ["ACCT-2", "ACCT-3", "ACCT-4"],
                "amounts_usd": [9500.0],
            },
            {
                "statement": "One second-hop payment is far larger than the rest.",
                "tx_ids": [tx_ids[5]],
                "accounts": ["ACCT-3", "ACCT-7"],
                "amounts_usd": [9000000.0],
            },
        ],
        "open_questions": ["Who owns ACCT-7?", "Is the 9,000,000 USD payment a data error?"],
        "evidence_limitations": "Only a 72 h window around the alert is shown.",
    }


def create() -> None:
    drop()
    with admin("postgres") as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(NAME)))
    with admin(NAME) as conn:
        conn.execute((CONTRACTS / "postgres_schema.sql").read_text())
        conn.execute((CONTRACTS / "study_schema.sql").read_text())
        for pos, (mode, practice) in enumerate(
            (("baseline", True), ("assisted", False), ("assisted", False)), start=1
        ):
            seed_case(conn, pos, mode, practice)
    print(f"{NAME} ready: reviewer {REVIEWER} has 3 cases (position 1 = practice, baseline)")


def seed_case(conn: psycopg.Connection, pos: int, mode: str, practice: bool) -> None:
    key = f"A:s{pos}"  # one case per (bank, subject, day)
    doc, tx_ids = evidence(1000 * pos, key)
    case = conn.execute(
        "INSERT INTO cases (bank_id, subject_key, case_day, status, max_score) "
        "VALUES (%s, %s, %s, 'ready', %s) RETURNING case_id",
        (REVIEWER, key, DAY, 0.9 - 0.1 * pos),
    ).fetchone()[0]
    for i, tx in enumerate(
        tx_ids[:2]
    ):  # two alerts: the page shows the highest score's top_contribs
        conn.execute(
            "INSERT INTO alerts (tx_id, case_id, bank_id, sender_key, receiver_key, event_ts_ms, "
            "amount_paid_usd_cents, score, threshold, threshold_version, model_name, "
            "model_version, spec_version, feature_values, top_contribs, connector_ts_ms, "
            "features_ts_ms, scored_ts_ms, alert_ts_ms) VALUES (%s, %s, %s, %s, 'A:r', %s, %s, "
            "%s, 0.5, 'tv1', 'aml-xgb', '3', 1, %s, %s, 1, 1, 1, 1)",
            (
                tx,
                case,
                REVIEWER,
                key,
                T0 + i * 3_600_000,
                9_500_00,
                0.9 - 0.1 * pos - 0.05 * i,
                Jsonb({"out_degree_24h": 9}),
                Jsonb(
                    [
                        {"feature": "out_degree_24h", "value": 9.0, "contribution": 0.7},
                        {"feature": "amount_zscore", "value": 3.41, "contribution": 0.42},
                        {"feature": "n_distinct_receivers_1h", "value": 3.0, "contribution": 0.3},
                        {"feature": "account_age_days", "value": 400.0, "contribution": -0.2},
                        {"feature": "is_cross_bank", "value": 0.0, "contribution": -0.05},
                        {"feature": "in_degree_24h", "value": 1.0, "contribution": 0.02},
                    ]
                ),
            ),
        )
    conn.execute(
        "INSERT INTO case_evidence (case_id, as_of_tx_id, as_of_ts_ms, evidence) "
        "VALUES (%s, %s, 1, %s)",
        (case, tx_ids[0], Jsonb(doc)),
    )
    conn.execute(
        "INSERT INTO case_drafts (case_id, attempt, model, prompt_version, draft, "
        "validator_status) VALUES (%s, 1, 'demo', 'v1', %s, 'pass')",
        (case, Jsonb(draft(tx_ids))),
    )
    for actor, action in (("system:alerts", "alert_attached"), ("system:agent", "draft_created")):
        conn.execute(
            "INSERT INTO audit_log (case_id, bank_id, actor, action) VALUES (%s, %s, %s, %s)",
            (case, REVIEWER, actor, action),
        )
    conn.execute(
        "INSERT INTO study_assignments (bank_id, case_id, source_case_id, mode, position, practice)"
        " VALUES (%s, %s, %s, %s, %s, %s)",
        (REVIEWER, case, 900 + pos, mode, pos, practice),
    )


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "create"
    {"create": create, "drop": drop}[cmd]()
