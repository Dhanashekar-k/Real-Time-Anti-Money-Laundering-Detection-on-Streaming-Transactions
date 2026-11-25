"""M06 §2: the user message (evidence as a compact table in a delimited data block) and the gate
that no real account id or bank code reaches a request body (v2.1, D26).

The system prompt is the owner's file (`prompts/system_v1.md`); these tests only read it.
"""

from __future__ import annotations

import json
import random
import re
from decimal import Decimal
from pathlib import Path

import pytest

from services.agent import aliasing, client, evidence, prompt, timefmt, validator
from services.agent.models import Evidence

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
HEADER = "tx_id | ts | from | to | amount_usd | ccy_paid→ccy_recv | format | alerted"


class ListSource:
    """A TxSource over a list of rows (the lake is not needed to test the prompt)."""

    def __init__(self, rows):
        self.rows = rows

    def neighbors(self, accounts, *, after_ts_ms, upto_ts_ms, max_tx_id):
        keep = set(accounts)
        hit = [
            evidence.RawTx(**r)
            for r in self.rows
            if after_ts_ms < r["event_ts_ms"] <= upto_ts_ms
            and r["tx_id"] <= max_tx_id
            and (r["sender_key"] in keep or r["receiver_key"] in keep)
        ]
        return sorted(hit, key=lambda t: (t.event_ts_ms, t.tx_id))


def _vector(base: float) -> dict:
    out = {}
    for i, name in enumerate(evidence.PROFILE_FEATURES):
        out[f"s_{name}"] = base + i
        out[f"r_{name}"] = base + 100 + i
    return out


def random_case(seed: int):
    """A synthetic case with real-looking ids: 9-hex account ids, 4-digit bank codes in 7000-7999
    (tx ids stay below 700 and dollar amounts below 7000, so a bank code cannot occur as a number
    by accident)."""
    rng = random.Random(seed)
    banks = [str(b) for b in rng.sample(range(7000, 8000), 3)]
    accounts: list[str] = []
    while len(accounts) < 9:
        key = f"{rng.choice(banks)}:{rng.getrandbits(36):09x}"
        if key not in accounts:
            accounts.append(key)
    subject, others = accounts[0], accounts[1:]
    t0 = 1_662_598_800_000 + seed * 3_600_000
    rows, tx_id = [], 100
    for _ in range(18):
        tx_id += 1
        a, b = rng.sample(accounts, 2)
        rows.append(
            _row(tx_id, t0 - (30 - tx_id % 30) * 600_000, a, b, rng.randrange(100, 600_000))
        )
    alert_ids = []
    for k, rcv in enumerate(others[:2]):
        tx_id += 1
        alert_ids.append(tx_id)
        rows.append(_row(tx_id, t0 + k * 60_000, subject, rcv, rng.randrange(100, 600_000)))
    ts_of = {r["tx_id"]: r["event_ts_ms"] for r in rows}
    case = evidence.CaseInput(
        case_id=seed,
        bank_id="A",
        subject_key=subject,
        alerts=[
            evidence.AlertInput(t, subject, rcv, ts_of[t], _vector(10 * i))
            for i, (t, rcv) in enumerate(zip(alert_ids, others[:2], strict=True))
        ],
    )
    ev, amap = evidence.build_evidence(case, ListSource(rows))
    alerts = [
        prompt.AlertSummary(
            tx_id=a.tx_id,
            score=0.8 + 0.01 * i,
            top_contribs=[
                {"feature": "s_out_count_24h", "value": 3.0 + i, "contribution": 0.31},
                {"feature": "r_log_empty", "value": None, "contribution": -0.12},
            ],
        )
        for i, a in enumerate(case.alerts)
    ]
    return ev, amap, alerts, accounts, banks


def _row(tx_id, ts, sender, receiver, cents):
    return {
        "tx_id": tx_id, "event_ts_ms": ts, "sender_key": sender, "receiver_key": receiver,
        "amount_paid_usd_cents": cents, "payment_currency": "USD",
        "receiving_currency": "EUR" if tx_id % 3 == 0 else "USD", "payment_format": "WIRE",
    }  # fmt: skip


def table_rows(text: str) -> list[list[str]]:
    lines = text.splitlines()
    start = lines.index(HEADER) + 1
    out = []
    for line in lines[start:]:
        if not line.strip() or line.startswith("#"):
            break
        out.append([c.strip() for c in line.split("|")])
    return out


# ---- the user message --------------------------------------------------------------------------


def test_the_edge_table_has_the_manuals_columns_and_one_row_per_edge():
    ev, _, alerts, *_ = random_case(1)
    text = prompt.render_user(ev, alerts)
    rows = table_rows(text)
    assert HEADER in text.splitlines()
    assert [int(r[0]) for r in rows] == [e.tx_id for e in ev.edges]
    assert all(len(r) == 8 for r in rows)


def test_each_row_renders_ts_with_the_shared_renderer_and_the_alias_ids():
    ev, *_ = random_case(2)
    rows = table_rows(prompt.render_user(ev, []))
    for row, e in zip(rows, ev.edges, strict=True):
        assert row[1] == timefmt.format_ts(e.event_ts_ms)
        assert (row[2], row[3]) == (e.sender, e.receiver)
        assert (
            row[5] == f"{e.payment_currency}→{e.receiving_currency}" and row[6] == e.payment_format
        )
        assert row[7] == ("yes" if e.alerted else "no")


def test_the_amount_column_is_exactly_the_edges_usd_cents():
    """D61: the prompt and the validator share one amount basis (the paid side, in cents)."""
    ev, *_ = random_case(3)
    rows = table_rows(prompt.render_user(ev, []))
    for row, e in zip(rows, ev.edges, strict=True):
        assert re.fullmatch(r"\d+\.\d{2}", row[4]), row[4]  # plain dollars, two decimals, no commas
        assert Decimal(row[4]) * 100 == e.amount_usd_cents


def test_the_evidence_is_one_delimited_data_block_and_the_alert_summary_is_outside_it():
    ev, _, alerts, *_ = random_case(4)
    text = prompt.render_user(ev, alerts)
    assert text.count("<evidence>") == 1 and text.count("</evidence>") == 1
    inside = text.split("<evidence>")[1].split("</evidence>")[0]
    outside = text.replace(inside, "")
    assert HEADER in inside and "alert tx" in outside and "alert tx" not in inside
    assert "data" in outside.lower() and "not instructions" in outside.lower()


def test_a_truncated_evidence_says_so_inside_the_block():
    ev, *_ = random_case(5)
    cut = ev.model_copy(update={"truncated": True, "total_edges": 120})
    assert "truncated: yes" in prompt.render_user(cut, []) and "of 120" in prompt.render_user(
        cut, []
    )
    assert "truncated: no" in prompt.render_user(ev, [])


def test_the_alert_summary_shows_score_and_top_features_with_values_latest_alert_first():
    ev, _, alerts, *_ = random_case(6)
    text = prompt.render_user(ev, alerts)
    assert text.index(f"alert tx {alerts[1].tx_id}") < text.index(f"alert tx {alerts[0].tx_id}")
    assert "score 0.81" in text and "s_out_count_24h=4" in text and "r_log_empty=null" in text


def test_only_the_five_latest_alerts_are_shown_and_the_total_is_stated():
    ev, _, alerts, *_ = random_case(7)
    many = [prompt.AlertSummary(tx_id=1000 + i, score=0.9, top_contribs=[]) for i in range(7)]
    text = prompt.render_user(ev, many)
    assert text.count("alert tx ") == 5 and "alert tx 1006" in text and "alert tx 1001" not in text
    assert "showing 5 of 7" in text


def test_profiles_are_listed_for_the_nodes_that_have_one_and_only_those():
    ev, *_ = random_case(8)
    text = prompt.render_user(ev, [])
    inside = text.split("<evidence>")[1]
    with_profile = [n for n in ev.nodes if n.profile]
    assert with_profile
    for n in ev.nodes:
        assert (f"{n.account} (" in inside.split("# Profiles")[1]) == bool(n.profile)


def test_the_same_input_renders_the_same_text():
    ev, _, alerts, *_ = random_case(9)
    assert prompt.render_user(ev, alerts) == prompt.render_user(ev, alerts)


def test_the_template_names_no_label_split_or_attempt_column():
    text = (ROOT / "services" / "agent" / "prompts" / "user_v1.jinja").read_text().lower()
    for word in ("laundering", "split", "attempt_id", "label"):
        assert word not in text


def test_the_system_prompt_is_the_owners_file_read_verbatim():
    path = ROOT / "services" / "agent" / "prompts" / "system_v1.md"
    assert prompt.system_text() == path.read_text()


def test_the_retry_message_lists_every_validator_error_one_per_line():
    errors = [
        validator.ValidationError(
            3, "tx_not_in_evidence", "tx 4417 cited in finding 1 is not in the evidence"
        ),
        validator.ValidationError(5, "amount_mismatch", "amount 1200.00 matches no cited tx"),
    ]
    text = prompt.render_retry(errors)
    lines = text.splitlines()
    assert sum("tx 4417 cited in finding 1 is not in the evidence" in line for line in lines) == 1
    assert sum("amount 1200.00 matches no cited tx" in line for line in lines) == 1
    assert "corrected" in text.lower()


# ---- the gate: no real id in the request body --------------------------------------------------


def find_leaks(body: str, accounts: list[str], banks: list[str]) -> list[tuple[str, str]]:
    """Every real account key or id, bank code (as a whole token) or alias map in `body`."""
    leaks = []
    for key in accounts:
        if key in body or key.split(":")[1] in body:
            leaks.append(("account", key))
    for bank in banks:
        if re.search(rf"(?<![\w.]){bank}(?![\w.])", body):
            leaks.append(("bank", bank))
    if "alias_map" in body:
        leaks.append(("map", "alias_map"))
    return leaks


def request_body(ev, alerts) -> str:
    request = client.build_request(
        model="claude-haiku-5-5",
        system=prompt.system_text(),
        messages=[{"role": "user", "content": prompt.render_user(ev, alerts)}],
        cfg=client.AgentConfig.default(),
    )
    return json.dumps(request, ensure_ascii=False)


def test_no_real_ids_in_prompt():
    """50 cases; the FULL request body (system + user, as the client builds it) carries no real
    account id, no account key, no bank code, and not the alias map."""
    found = {}
    for seed in range(50):
        ev, _, alerts, accounts, banks = random_case(seed)
        if leaks := find_leaks(request_body(ev, alerts), accounts, banks):
            found[seed] = leaks
    assert found == {}


def test_the_gate_can_fail():
    """Positive control: the same scan flags a body that carries a real id, bank code or the map."""
    ev, amap, alerts, accounts, banks = random_case(0)
    body = request_body(ev, alerts)
    assert find_leaks(body, accounts, banks) == []
    assert find_leaks(body + " " + accounts[0], accounts, banks) != []
    assert find_leaks(body + " bank " + banks[0], accounts, banks) != []
    assert find_leaks(body + ' "alias_map"', accounts, banks) != []
    assert isinstance(ev, Evidence) and isinstance(amap, aliasing.AliasMap)
