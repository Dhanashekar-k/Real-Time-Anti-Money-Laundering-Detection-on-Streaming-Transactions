"""M06 §1: the deterministic evidence of a case (2-hop, 72 h, cut off at the alert, aliased).

The lake is replaced by a fake that serves one Arrow table per UTC day, so the real DuckDB query,
the day cache, the neighbourhood expansion, the cap, the aliasing and the profiles all run.
Only the Iceberg loader is faked (its own test checks what it asks the table for).
"""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime

import pyarrow as pa
import pytest

from services.agent import aliasing, evidence
from services.agent.models import Evidence

pytestmark = pytest.mark.unit

H = 3_600_000
DAY = 86_400_000


def ms(iso: str) -> int:
    return int(datetime.fromisoformat(iso).replace(tzinfo=UTC).timestamp() * 1000)


T0 = ms("2022-09-08T01:00:00")
SUBJ, CP, CP2 = "0210:S0001", "0220:C0001", "0220:C0002"
X1, Y1, Z1, Z2 = "0210:X0001", "0305:Y0001", "0305:Z0001", "0305:Z0002"
OLD2, Q1, Q2 = "0210:O0002", "0210:Q0001", "0210:Q0002"


def tx(tx_id, ts, sender, receiver, cents=1000, fmt="WIRE"):
    return {
        "tx_id": tx_id,
        "event_ts_ms": ts,
        "sender_key": sender,
        "receiver_key": receiver,
        "amount_paid_usd_cents": cents,
        "payment_currency": "USD",
        "receiving_currency": "USD",
        "payment_format": fmt,
    }


class FakeLake:
    """Serves the evidence columns of the rows of one UTC day, like IcebergDayLoader."""

    def __init__(self, rows, extra_column=None):
        self.rows, self.extra_column, self.calls = rows, extra_column, []

    def __call__(self, day_start_ms: int) -> pa.Table:
        self.calls.append(day_start_ms)
        day = [r for r in self.rows if day_start_ms <= r["event_ts_ms"] < day_start_ms + DAY]
        cols = {c: [r[c] for r in day] for c in evidence.EVIDENCE_COLUMNS}
        schema = pa.schema(
            [(c, pa.int64() if c in _INT else pa.string()) for c in evidence.EVIDENCE_COLUMNS]
        )
        if self.extra_column:
            cols[self.extra_column] = [0] * len(day)
            schema = schema.append(pa.field(self.extra_column, pa.int64()))
        return pa.table(cols, schema=schema)


_INT = {"tx_id", "event_ts_ms", "amount_paid_usd_cents"}


def fv(base: float) -> dict:
    """A stored feature vector whose s_ and r_ profile values say which alert they came from."""
    out = {}
    for i, name in enumerate(evidence.PROFILE_FEATURES):
        out[f"s_{name}"] = base + i
        out[f"r_{name}"] = base + 100 + i
    return out


def profile(base: float, offset: int) -> dict:
    return {n: base + offset + i for i, n in enumerate(evidence.PROFILE_FEATURES)}


AS_OF_TS = T0 + 10 * 60_000
LO = AS_OF_TS - 72 * H


def main_rows():
    return [
        tx(990, LO - 60_000, SUBJ, OLD2),  # just outside the window
        tx(991, LO, SUBJ, OLD2),  # exactly at the lower bound: excluded (start exclusive)
        tx(992, LO + 60_000, SUBJ, OLD2),  # first minute inside
        tx(1000, T0 - 5 * H, Q1, Q2),  # unrelated accounts
        tx(1001, T0 - 2 * H, X1, SUBJ),
        tx(1002, T0, SUBJ, CP, 1210_55),
        tx(1003, T0 + 60_000, CP, Y1),
        tx(1004, T0 + 120_000, Y1, Z1),
        tx(1005, T0 + 180_000, Z1, Z2),  # three hops from the subject: not in the evidence
        tx(1007, AS_OF_TS, X1, CP2),  # same instant as the cutoff, lower tx_id: kept
        tx(1008, AS_OF_TS, SUBJ, CP2, 987_60),
        tx(1009, T0 + 20 * 60_000, SUBJ, CP),  # after the cutoff
        tx(1010, AS_OF_TS, SUBJ, CP2),  # same instant, higher tx_id: after the cutoff
    ]


def main_case():
    return evidence.CaseInput(
        case_id=7,
        bank_id="A",
        subject_key=SUBJ,
        alerts=[
            evidence.AlertInput(1002, SUBJ, CP, T0, fv(10)),
            evidence.AlertInput(1008, SUBJ, CP2, AS_OF_TS, fv(20)),
        ],
    )


def build(rows=None, case=None, lake=None):
    lake = lake or FakeLake(rows or main_rows())
    source = evidence.ArrowTxSource(lake)
    return evidence.build_evidence(case or main_case(), source), lake


# ---- what is in the evidence -------------------------------------------------------------------


def test_the_neighbourhood_is_two_hops_inside_the_72h_window_up_to_the_alert():
    (ev, _), _ = build()
    assert [e.tx_id for e in ev.edges] == [992, 1001, 1002, 1003, 1004, 1007, 1008]
    assert (ev.as_of_tx_id, ev.as_of_ts_ms) == (1008, AS_OF_TS)
    assert not ev.truncated and ev.total_edges == 7


def test_every_edge_is_inside_the_window_and_not_after_the_cutoff():
    (ev, _), _ = build()
    for e in ev.edges:
        assert LO < e.event_ts_ms <= ev.as_of_ts_ms
        assert e.tx_id <= ev.as_of_tx_id


def test_edges_are_in_event_order_with_the_tx_id_breaking_ties():
    (ev, _), _ = build()
    keys = [(e.event_ts_ms, e.tx_id) for e in ev.edges]
    assert keys == sorted(keys)
    assert [e.tx_id for e in ev.edges][-2:] == [1007, 1008]  # same instant


def test_the_amount_is_the_paid_side_in_usd_cents_and_the_alerted_edges_are_flagged():
    (ev, _), _ = build()
    by_id = {e.tx_id: e for e in ev.edges}
    assert by_id[1002].amount_usd_cents == 121055 and by_id[1008].amount_usd_cents == 98760
    assert {e.tx_id for e in ev.edges if e.alerted} == {1002, 1008}
    assert by_id[1002].payment_format == "WIRE" and by_id[1002].payment_currency == "USD"


def test_hops_are_the_distance_from_the_subject_and_the_alert_counterparties_are_hop_0():
    (ev, amap), _ = build()
    hop = {amap.real_account(n.account): n.hop for n in ev.nodes}
    assert hop == {SUBJ: 0, CP: 0, CP2: 0, X1: 1, OLD2: 1, Y1: 1, Z1: 2}


def test_nodes_are_exactly_the_endpoints_of_the_kept_edges():
    (ev, _), _ = build()
    ends = {e.sender for e in ev.edges} | {e.receiver for e in ev.edges}
    assert {n.account for n in ev.nodes} == ends


def test_a_case_whose_alerted_tx_is_not_in_the_lake_is_an_error():
    case = main_case()
    case.alerts.append(evidence.AlertInput(1100, SUBJ, CP, AS_OF_TS, None))
    with pytest.raises(evidence.EvidenceError, match="1100"):
        build(case=case)


# ---- aliasing and profiles ---------------------------------------------------------------------


def test_the_subject_is_acct_1_and_the_rest_follow_in_edge_order():
    (ev, amap), _ = build()
    assert amap.account(SUBJ) == "ACCT-1"
    assert [amap.account(k) for k in (OLD2, X1, CP, Y1, Z1, CP2)] == [
        f"ACCT-{i}" for i in range(2, 8)
    ]
    assert amap.bank_of(SUBJ) == "BANK-1" and amap.bank_of(CP) == "BANK-2"
    assert amap.bank_of(Y1) == "BANK-3"
    assert [n.account for n in ev.nodes] == [f"ACCT-{i}" for i in range(1, 8)]


def test_no_real_account_id_or_bank_code_is_in_the_aliased_evidence():
    (ev, amap), _ = build()
    strings: list[str] = []

    def walk(o):
        if isinstance(o, dict):
            for k, v in o.items():
                strings.append(str(k))
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)
        elif isinstance(o, str):
            strings.append(o)

    walk(json.loads(ev.model_dump_json()))
    real = [k.split(":")[1] for k in amap.accounts] + list(amap.banks)
    assert [s for s in strings for r in real if r in s] == []


def test_the_subject_profile_is_the_senders_state_a_counterparty_the_receivers_of_its_alert():
    (ev, amap), _ = build()
    prof = {amap.real_account(n.account): n.profile for n in ev.nodes}
    assert prof[SUBJ] == profile(20, 0)  # s_ of alert 1008
    assert prof[CP] == profile(10, 100)  # r_ of alert 1002
    assert prof[CP2] == profile(20, 100)  # r_ of alert 1008
    assert prof[X1] is None


def test_an_alert_without_a_stored_vector_gives_no_profile():
    case = main_case()
    case.alerts[:] = [
        evidence.AlertInput(a.tx_id, a.sender_key, a.receiver_key, a.event_ts_ms, {})
        for a in case.alerts
    ]
    (ev, _), _ = build(case=case)
    assert all(n.profile is None for n in ev.nodes)


def test_the_profile_features_exist_for_both_roles_in_the_feature_spec():
    from pathlib import Path

    names = set(
        (Path(__file__).resolve().parents[2] / "features" / "feature_names_v1.txt")
        .read_text()
        .split()
    )
    for prefix in ("s_", "r_"):
        assert {prefix + n for n in evidence.PROFILE_FEATURES} <= names


# ---- the cap -----------------------------------------------------------------------------------


def cap_rows():
    base = ms("2022-09-08T00:00:00")
    rows = [tx(3000, base + 3_000_000, SUBJ, CP, 100), tx(3001, base + 3_001_000, SUBJ, CP2, 200)]
    rows += [
        tx(100 + i, base + (100 + i) * 1000, SUBJ, f"0210:P{i:04d}", 50_000 + i) for i in range(30)
    ]
    rows += [
        tx(200 + i, base + (200 + i) * 1000, CP, f"0305:W{i:04d}", 1_000_000 + 10 * i)
        for i in range(evidence.MAX_EDGES + 8)  # the second ring alone overflows the cap
    ]
    return rows


def cap_case():
    return evidence.CaseInput(
        case_id=9,
        bank_id="A",
        subject_key=SUBJ,
        alerts=[
            evidence.AlertInput(3000, SUBJ, CP, ms("2022-09-08T00:50:00"), None),
            evidence.AlertInput(3001, SUBJ, CP2, ms("2022-09-08T00:50:01"), None),
        ],
    )


def test_the_cap_keeps_alerted_first_then_subject_edges_then_the_largest_amounts():
    (ev, _), _ = build(rows=cap_rows(), case=cap_case())
    kept = {e.tx_id for e in ev.edges}
    n2 = evidence.MAX_EDGES + 8  # second-ring edges; 32 slots go to the alerted and subject edges
    expected = {3000, 3001} | set(range(100, 130)) | {200 + i for i in range(40, n2)}
    assert kept == expected and len(ev.edges) == evidence.MAX_EDGES
    assert ev.truncated and ev.total_edges == evidence.MAX_EDGES + 40


def test_the_cap_is_150_d64():
    # D64: the p90 of total_edges (5,676) is above the 150 ceiling, so the ceiling is the cap
    assert evidence.MAX_EDGES == 150


def test_after_the_cap_the_nodes_are_still_the_endpoints_of_the_kept_edges_and_the_subject():
    (ev, _), _ = build(rows=cap_rows(), case=cap_case())
    ends = {e.sender for e in ev.edges} | {e.receiver for e in ev.edges}
    assert {n.account for n in ev.nodes} == ends and len(ev.nodes) == evidence.MAX_EDGES + 1


# ---- the source: day cache, columns, SQL -------------------------------------------------------


def test_each_day_is_loaded_once_even_if_two_queries_need_it():
    (_, _), lake = build()
    assert len(lake.calls) == len(set(lake.calls))
    assert sorted(lake.calls) == [d * DAY for d in range((LO + 1) // DAY, AS_OF_TS // DAY + 1)]


def test_a_loader_that_returns_a_column_outside_the_whitelist_is_refused():
    lake = FakeLake(main_rows(), extra_column="is_laundering")
    with pytest.raises(evidence.LeakageError, match="is_laundering"):
        build(lake=lake)


def test_the_column_whitelist_and_the_sql_name_no_label_split_or_pattern_column():
    banned = re.compile(r"laundering|split|pattern|attempt|label", re.IGNORECASE)
    assert [c for c in evidence.EVIDENCE_COLUMNS if banned.search(c)] == []
    assert not banned.search(evidence.NEIGHBORS_SQL)


def test_the_iceberg_loader_asks_for_the_whitelisted_columns_and_a_millis_range_only():
    class Scan:
        def to_arrow(self):
            return FakeLake([])(0)

    class Table:
        def __init__(self):
            self.calls = []

        def scan(self, *, row_filter, selected_fields):
            self.calls.append((row_filter, selected_fields))
            return Scan()

    table = Table()
    evidence.IcebergDayLoader(table)(2 * DAY)
    ((row_filter, fields),) = table.calls
    assert tuple(fields) == evidence.EVIDENCE_COLUMNS
    assert set(re.findall(r"[A-Za-z_]+", row_filter)) <= {"event_ts_ms", "AND", "and"}
    assert f"event_ts_ms >= {2 * DAY}" in row_filter and f"event_ts_ms < {3 * DAY}" in row_filter


# ---- the stored document -----------------------------------------------------------------------


def test_the_stored_document_keeps_the_alias_map_beside_the_aliased_evidence_and_round_trips():
    (ev, amap), _ = build()
    doc = json.loads(json.dumps(evidence.evidence_to_doc(ev, amap)))
    assert set(doc) == {"nodes", "edges", "truncated", "total_edges", "alias_map"}
    back_ev, back_map = evidence.evidence_from_doc(ev.as_of_tx_id, ev.as_of_ts_ms, doc)
    assert back_ev == ev and back_map == amap
    assert isinstance(back_ev, Evidence) and isinstance(back_map, aliasing.AliasMap)


def test_a_stored_profile_comes_back_in_the_builders_key_order():
    """Postgres JSONB does not keep object key order, and the prompt writes a profile in key order:
    without this the stored evidence renders to a different request than the one first sent."""
    (ev, amap), _ = build()
    doc = json.loads(json.dumps(evidence.evidence_to_doc(ev, amap), sort_keys=True))
    back_ev, _ = evidence.evidence_from_doc(ev.as_of_tx_id, ev.as_of_ts_ms, doc)
    orders = [list(n.profile) for n in back_ev.nodes if n.profile]
    assert orders and all(o == list(evidence.PROFILE_FEATURES) for o in orders)
