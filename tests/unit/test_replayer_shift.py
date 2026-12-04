"""`replayer --shift`: what a bank sends changes from a day on; nothing else does."""

from decimal import Decimal

import pytest

from stream.replayer.replayer import parse_shift

pytestmark = pytest.mark.unit

D9 = 1_662_681_600_000  # 2022-09-09 00:00 UTC


def row(tx_id=1, ts=D9, paid=1001, recv=2005, cur="USD"):
    return {"tx_id": tx_id, "event_ts_ms": ts, "amount_paid_minor": paid,
            "amount_received_minor": recv, "payment_currency": cur, "receiving_currency": "USD",
            "sender_account": "x"}  # fmt: skip


SCALE = "bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=3"


def test_parse_accepts_both_bank_spellings_and_reads_the_day():
    s = parse_shift(SCALE)
    assert (s.bank, s.from_ms, s.kind, s.factor) == ("B", D9, "amount_scale", Decimal(3))
    assert parse_shift(SCALE.replace("bank_b", "B")).bank == "B"


@pytest.mark.parametrize(
    "text",
    [
        "bank=bank_b,from_day=2022-09-09,kind=amount_scale",  # no factor
        "bank=bank_d,from_day=2022-09-09,kind=amount_scale,factor=3",
        "bank=bank_b,from_day=2022-09-09,kind=nonsense,factor=3",
        "bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=0",
        "bank=bank_b,from_day=2022-09-09,kind=currency_mix,factor=1.5",
        "bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=3,color=red",
    ],
)
def test_parse_refuses_a_bad_spec(text):
    with pytest.raises(ValueError):
        parse_shift(text)


def test_amount_scale_changes_both_amounts_of_that_bank_from_that_day_only():
    s = parse_shift(SCALE)
    assert s.apply("B", row())["amount_paid_minor"] == 3003
    assert s.apply("B", row())["amount_received_minor"] == 6015
    assert s.apply("A", row()) == row()  # the other bank
    assert s.apply("B", row(ts=D9 - 1)) == row(ts=D9 - 1)  # the day before
    r = s.apply("B", row())
    assert {k: v for k, v in r.items() if "amount" not in k} == {
        k: v for k, v in row().items() if "amount" not in k
    }


def test_amount_scale_rounds_half_even_in_decimals_not_floats():
    s = parse_shift("bank=B,from_day=2022-09-09,kind=amount_scale,factor=0.5")
    assert [s.apply("B", row(paid=p))["amount_paid_minor"] for p in (1, 3, 5, 2)] == [0, 2, 2, 1]
    assert all(isinstance(s.apply("B", row())[k], int) for k in ("amount_paid_minor",))


def test_currency_mix_moves_a_fixed_share_deterministically():
    s = parse_shift("bank=B,from_day=2022-09-09,kind=currency_mix,factor=0.3")
    moved = [s.apply("B", row(tx_id=i))["payment_currency"] == "EUR" for i in range(1, 20001)]
    assert 0.27 < sum(moved) / len(moved) < 0.33
    again = [s.apply("B", row(tx_id=i))["payment_currency"] == "EUR" for i in range(1, 20001)]
    assert moved == again  # the same rows every run
    assert s.apply("B", row(paid=7))["amount_paid_minor"] == 7  # amounts untouched


def test_currency_mix_target_can_be_chosen():
    s = parse_shift("bank=B,from_day=2022-09-09,kind=currency_mix,factor=1,to=GBP")
    assert s.apply("B", row())["payment_currency"] == "GBP"
