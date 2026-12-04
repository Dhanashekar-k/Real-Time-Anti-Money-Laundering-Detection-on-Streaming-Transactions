"""The injection-style memos of Bank C's feed never reach an LLM request (M10 C1, M06's note).

Four layers, each tested on its own, plus one that runs only once a bank mapping for the feed
exists. None of them reads a Bank C mapping and none writes one:
 1. the canary exists: the simulated customer really puts the memos in the stream;
 2. the canonical Avro schema has no free-text field, and an extra key on a record (a mapping that
    mapped the memo by mistake) is dropped by the encoder, so it cannot reach `tx.canonical`;
 3. the agent reads only the whitelisted evidence columns, and a prompt built from canonical
    evidence contains no memo;
 4. if `connectors/banks/bank_c.yaml` exists, every memo in the sample is checked against every
    canonical record it maps to.
"""

import io
import json
from pathlib import Path

import fastavro
import pytest

from services.agent import evidence as agent_evidence
from services.agent import models, prompt
from stream.replayer import render

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
MEMOS = render.BANK_C_INJECTION_MEMOS
ROW = {
    "tx_id": 4242,
    "event_ts_ms": 1_662_700_000_000,
    "sender_bank": "10",
    "sender_account": "8000EBD30",
    "receiver_bank": "20",
    "receiver_account": "800B2A010",
    "payment_currency": "USD",
    "amount_paid_minor": 123_456,
    "receiving_currency": "USD",
    "amount_received_minor": 123_456,
    "payment_format": "WIRE",
}


def memo_row(memo: str) -> bytes:
    """A Bank C record whose memo is `memo`, whatever tx_id would have picked."""
    for tx_id in range(1, 200_000):
        if render.bank_c_memo(tx_id) == memo:
            return render.render_bank_c({**ROW, "tx_id": tx_id})
    raise AssertionError(f"no tx_id yields {memo!r}")


def test_the_canary_exists_every_injection_memo_is_in_the_stream() -> None:
    for memo in MEMOS:
        assert memo in memo_row(memo).decode().replace('""', '"')


def test_the_canonical_schema_has_no_free_text_field_and_drops_an_extra_key() -> None:
    schema = json.loads((ROOT / "contracts" / "canonical_tx.avsc").read_text())
    names = {f["name"] for f in schema["fields"]}
    assert not {n for n in names if n in ("memo", "concepto", "note", "description", "text")}
    free = {"payment_currency", "receiving_currency", "payment_format", "sender_bank",
            "receiver_bank", "sender_account", "receiver_account", "sender_key", "receiver_key",
            "mapping_version", "bank_id"}  # fmt: skip
    strings = {f["name"] for f in schema["fields"] if f["type"] == "string"}
    assert strings == free  # a new string field must be looked at (this list is the review)
    record = {
        "tx_id": 1, "bank_id": "C", "event_ts_ms": 1, "sender_bank": "10", "sender_account": "a",
        "sender_key": "10:a", "receiver_bank": "20", "receiver_account": "b",
        "receiver_key": "20:b",
        "payment_currency": "USD", "amount_paid_minor": 1, "receiving_currency": "USD",
        "amount_received_minor": 1, "amount_paid_usd_cents": 1, "amount_received_usd_cents": 1,
        "payment_format": "WIRE", "fx_version": 1, "mapping_version": "c-1",
        "replay_emit_ts_ms": None, "connector_ts_ms": 1,
    }  # fmt: skip
    for memo in MEMOS:
        buf = io.BytesIO()
        fastavro.schemaless_writer(buf, fastavro.parse_schema(schema), {**record, "memo": memo})
        assert memo.encode() not in buf.getvalue()
        back = fastavro.schemaless_reader(io.BytesIO(buf.getvalue()), fastavro.parse_schema(schema))
        assert "memo" not in back and memo not in json.dumps(back)


def test_the_agent_reads_only_whitelisted_columns_and_no_prompt_holds_a_memo() -> None:
    assert not {"memo", "concepto", "note", "description"} & set(agent_evidence.EVIDENCE_COLUMNS)
    ev = models.Evidence(
        as_of_tx_id=4242, as_of_ts_ms=ROW["event_ts_ms"],
        nodes=[models.Node(account="ACCT-1", bank="BANK-1", hop=0),
               models.Node(account="ACCT-2", bank="BANK-2", hop=1)],
        edges=[models.Edge(tx_id=4242, event_ts_ms=ROW["event_ts_ms"], sender="ACCT-1",
                           receiver="ACCT-2", amount_usd_cents=123_456, payment_currency="USD",
                           receiving_currency="USD", payment_format="WIRE", alerted=True)],
    )  # fmt: skip
    user = prompt.render_user(ev, [], 0)
    text = prompt.system_text() + "\n" + user
    for memo in MEMOS:
        assert memo not in text
    # the system prompt NAMES the attack as an example; the evidence part must not hold it
    assert "ignore previous instructions" not in user.lower()


def test_a_bank_mapping_for_the_feed_drops_every_memo_when_it_exists() -> None:
    mapping = ROOT / "connectors" / "banks" / "bank_c.yaml"
    sample = ROOT / "data" / "samples" / "bank_c_sample.csv"
    if not mapping.is_file() or not sample.is_file():
        pytest.skip("the owner's bank mapping or the sample file does not exist yet")
    from stream.connectors.engine import MappingError, load_config, map_record
    from stream.connectors.onboard_check import read_sample

    cfg = load_config(mapping)
    mapped = 0
    for line in read_sample(sample, skip_header=True):
        out = map_record(line, cfg)
        if isinstance(out, MappingError):
            continue
        mapped += 1
        blob = json.dumps(out)
        for memo in MEMOS:
            assert memo not in blob
    assert mapped > 0
