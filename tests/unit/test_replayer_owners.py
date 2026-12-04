"""`--owners` (M10, D87 b): 2 is today's output byte for byte; 3 adds Bank C and moves nobody else
by accident. A fake table stands in for the lake (see test_replayer.py)."""

import hashlib
from typing import Any

import pytest

from stream.replayer import owners, render
from stream.replayer.replayer import TOPICS, ListSink, Pacer, parse_shift, replay
from tests.unit.test_replayer import D1, DAY, FakeTable, _table

pytestmark = pytest.mark.unit

FORMATS = ["ACH", "BITCOIN", "CASH", "CHEQUE", "CREDIT_CARD", "REINVESTMENT", "WIRE"]
CCY = ["USD", "EUR", "JPY", "BTC", "GBP"]

# sha256 over (topic, key, value, headers) of the 80 messages below, computed with the replayer as
# it was at a533e21, BEFORE `--owners` existed. If it changes, `--owners 2` is no longer
# today's output.
GOLDEN_OWNERS2_SHA256 = "51b1da3750292787338819e28a4798809994768d0f2b8e808c71b2a0829ffad1"


def fixed_rows() -> list[dict[str, Any]]:
    rows = []
    for i in range(1, 81):
        ccy = CCY[i % 5]
        rows.append(
            {
                "tx_id": i,
                "event_ts_ms": D1 + (i // 2) * 60_000 + (DAY if i > 40 else 0),
                "sender_bank": str(10 + i % 7),
                "sender_account": f"ACC{i % 11:03d}",
                "receiver_bank": str(20 + i % 5),
                "receiver_account": f"R{i % 13:03d}",
                "payment_currency": ccy,
                "amount_paid_minor": 1000 * i + 7,
                "receiving_currency": ccy if i % 3 else "USD",
                "amount_received_minor": 999 * i + 3,
                "payment_format": FORMATS[i % 7],
                "owner_bank_id": "A" if i % 2 else "B",
            }
        )
    return rows


def many_senders() -> list[dict[str, Any]]:
    """The same rows with 40 different sender banks, so all three owners occur."""
    return [{**r, "sender_bank": str(100 + r["tx_id"] % 40)} for r in fixed_rows()]


def run(rows: list[dict[str, Any]] | None = None, **kwargs: Any) -> ListSink:
    sink = ListSink()
    replay(
        FakeTable(_table(rows or fixed_rows())),
        sink,
        Pacer.asap(),
        lo_ms=D1,
        hi_ms=D1 + 3 * DAY,
        now_ms=lambda: 1_700_000_000_123,
        **kwargs,
    )
    return sink


def digest(sink: ListSink) -> str:
    h = hashlib.sha256()
    for m in sink.messages:
        h.update(repr((m.topic, m.key, m.value, m.headers)).encode())
    return h.hexdigest()


def test_owners_2_is_byte_identical_to_the_replayer_before_owners_existed() -> None:
    for kwargs in ({"banks": ("A", "B")}, {"banks": ("A", "B"), "owners": 2}, {}):
        sink = run(**kwargs)
        assert len(sink.messages) == 80
        assert digest(sink) == GOLDEN_OWNERS2_SHA256


def test_owners_3_assigns_by_the_hash_of_the_sender_bank_and_renders_each_in_its_format() -> None:
    rows = many_senders()
    sink = run(rows, owners=3)
    assert len(sink.messages) == 80
    by_topic = {t: 0 for t in TOPICS.values()}
    ordered = sorted(rows, key=lambda r: (r["event_ts_ms"], r["tx_id"]))
    for m, row in zip(sink.messages, ordered, strict=True):
        bank = owners.owner_bank_id(row["sender_bank"], 3)
        assert m.topic == TOPICS[bank]
        assert m.value == render.render(bank, row)
        assert m.key == f"{row['sender_bank']}:{row['sender_account']}".encode()
        by_topic[m.topic] += 1
    assert all(n > 0 for n in by_topic.values())  # the fixed slice has senders of all three


def test_owners_3_ignores_the_lakes_owner_column() -> None:
    flipped = [{**r, "owner_bank_id": "A"} for r in fixed_rows()]
    sink_a, sink_b = ListSink(), ListSink()
    for sink, rows in ((sink_a, fixed_rows()), (sink_b, flipped)):
        replay(
            FakeTable(_table(rows)),
            sink,
            Pacer.asap(),
            lo_ms=D1,
            hi_ms=D1 + 3 * DAY,
            now_ms=lambda: 1,
            owners=3,
        )
    assert digest(sink_a) == digest(sink_b)


def test_a_single_bank_shard_of_owners_3_is_that_banks_slice_of_the_full_run() -> None:
    rows = many_senders()
    full = run(rows, owners=3)
    for bank in "ABC":
        shard = run(rows, owners=3, banks=(bank,))
        expected = [m for m in full.messages if m.topic == TOPICS[bank]]
        assert [repr((m.topic, m.key, m.value)) for m in shard.messages] == [
            repr((m.topic, m.key, m.value)) for m in expected
        ]


def test_bank_c_does_not_exist_with_two_owners() -> None:
    with pytest.raises(ValueError, match="do not exist"):
        run(banks=("C",))
    with pytest.raises(ValueError, match="owners must be"):
        run(owners=4)


def test_a_shift_may_name_bank_c() -> None:
    assert parse_shift("bank=bank_c,from_day=2022-09-09,kind=amount_scale,factor=3").bank == "C"
