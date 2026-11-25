"""services/common/avro_wire.py: Confluent framing with a cached writer schema (M05)."""

import json
import struct
from pathlib import Path

import pytest

from services.common import avro_wire

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
FV = json.loads((ROOT / "contracts" / "feature_vector.avsc").read_text())
SCORE = json.loads((ROOT / "contracts" / "score.avsc").read_text())


class FakeRegistry:
    def __init__(self):
        self.schemas, self.calls = {}, 0

    def register(self, subject, schema_str):
        sid = 7
        self.schemas[sid] = schema_str
        return sid

    def get(self, schema_id):
        self.calls += 1
        return self.schemas[schema_id]


def fv(i=1, values=(1.5, None, 3.0)):
    return {
        "tx_id": i, "bank_id": "A", "event_ts_ms": 10, "sender_key": "A:s", "receiver_key": "A:r",
        "amount_paid_usd_cents": 99, "spec_version": 1, "values": list(values),
        "replay_emit_ts_ms": None, "connector_ts_ms": 11, "features_ts_ms": 12,
    }  # fmt: skip


def test_a_message_has_the_confluent_header_and_round_trips():
    reg = FakeRegistry()
    enc = avro_wire.Encoder(reg, "tx.features-value", FV)
    raw = enc.encode(fv())
    assert raw[0] == 0 and struct.unpack(">I", raw[1:5])[0] == 7
    dec = avro_wire.Decoder(reg, FV)
    assert dec.decode(raw) == fv()


def test_the_writer_schema_is_fetched_once_per_id_not_per_message():
    reg = FakeRegistry()
    raw = avro_wire.Encoder(reg, "s", FV).encode(fv())
    dec = avro_wire.Decoder(reg, FV)
    for _ in range(50):
        dec.decode(raw)
    assert reg.calls == 1


def test_a_writer_with_an_older_schema_is_read_with_the_reader_schema():
    """BACKWARD compatibility in practice: the writer lacks a field the reader has a default for."""
    old = json.loads(json.dumps(SCORE))
    old["fields"] = [f for f in old["fields"] if f["name"] != "top_contribs"]
    reg = FakeRegistry()
    rec = {
        k: v for k, v in {
            "tx_id": 1, "bank_id": "A", "event_ts_ms": 1, "sender_key": "s", "receiver_key": "r",
            "amount_paid_usd_cents": 1, "score": 0.5, "model_name": "m", "model_version": "1",
            "spec_version": 1, "is_candidate": False, "values": [], "replay_emit_ts_ms": None,
            "connector_ts_ms": 1, "features_ts_ms": 2, "scored_ts_ms": 3,
        }.items()
    }  # fmt: skip
    raw = avro_wire.Encoder(reg, "s", old).encode(rec)
    out = avro_wire.Decoder(reg, SCORE).decode(raw)
    assert out["top_contribs"] == [] and out["tx_id"] == 1


def test_bytes_that_are_not_confluent_framed_are_refused():
    dec = avro_wire.Decoder(FakeRegistry(), FV)
    with pytest.raises(avro_wire.NotFramed):
        dec.decode(b"\x01\x00\x00\x00\x07abc")
    with pytest.raises(avro_wire.NotFramed):
        dec.decode(b"\x00\x00")


def test_an_unregistered_schema_id_is_an_error_not_a_guess():
    reg = FakeRegistry()
    raw = avro_wire.Encoder(reg, "s", FV).encode(fv())
    with pytest.raises(KeyError):
        avro_wire.Decoder(FakeRegistry(), FV).decode(raw)
