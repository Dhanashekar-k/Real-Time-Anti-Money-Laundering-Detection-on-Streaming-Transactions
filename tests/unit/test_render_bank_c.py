"""Bank C's renderer on fixed rows (M10 §1). The simulated customer, not the platform: nothing
here reads or writes `connectors/banks/bank_c.yaml`."""

import csv
import io
from datetime import datetime
from typing import Any

import pytest

from features import money
from stream.replayer import render

pytestmark = pytest.mark.unit

D1 = 1_661_990_400_000  # 2022-09-01T00:00:00Z


def row(**over: Any) -> dict[str, Any]:
    base = {
        "tx_id": 123,
        "event_ts_ms": D1 + 20 * 60_000,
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
    return {**base, **over}


def fields(raw: bytes) -> list[str]:
    return next(csv.reader(io.StringIO(raw.decode("utf-8")), delimiter=";"))


def test_a_fixed_row_renders_exactly() -> None:
    f = fields(render.render_bank_c(row()))
    assert len(f) == 12 == len(render.BANK_C_COLUMNS)
    assert f[0] == "123"
    assert f[2] == "10" and f[4] == "20"
    assert f[3].endswith("-8000EBD30") and f[5].endswith("-800B2A010")
    assert f[6] == "1.234,56" and f[8] == "1.234,56"  # thousands dot, decimal comma
    assert f[7] == ""  # the receiving currency equals the paying one: empty
    assert f[9] == "USD"
    assert f[10] == "TRANSFERENCIA"


def test_the_message_is_one_semicolon_line_and_the_header_names_the_columns() -> None:
    raw = render.render_bank_c(row())
    assert b"\n" not in raw and b"\r" not in raw and raw.count(b";") >= 11
    assert fields(render.bank_c_header().encode()) == list(render.BANK_C_COLUMNS)


@pytest.mark.parametrize(
    ("minor", "currency", "text"),
    [
        (123_456, "USD", "1.234,56"),
        (5, "USD", "0,05"),
        (100_000_000, "USD", "1.000.000,00"),
        (999, "USD", "9,99"),
        (1_234, "JPY", "1.234"),  # no decimals: only the thousands dot
        (12, "JPY", "12"),
        (12_345, "BTC", "0,00012345"),
        (0, "EUR", "0,00"),
    ],
)
def test_amounts_use_a_decimal_comma_and_a_thousands_dot(
    minor: int, currency: str, text: str
) -> None:
    assert render.bank_c_amount(minor, currency) == text


def test_every_amount_reads_back_to_the_same_minor_units() -> None:
    for currency in money.EXPONENTS:
        for minor in (0, 1, 99, 100, 123_456, 98_765_432_101):
            text = render.bank_c_amount(minor, currency)
            plain = text.replace(".", "").replace(",", ".")
            assert money.to_minor(plain, currency) == minor


def test_timestamps_carry_an_offset_and_are_the_same_instant() -> None:
    seen = set()
    for tx_id in range(1, 500):
        ts = D1 + (tx_id * 60_000)
        text = render.bank_c_timestamp(ts, tx_id)
        moment = datetime.fromisoformat(text)
        assert moment.tzinfo is not None
        assert int(moment.timestamp() * 1000) == ts
        seen.add(text[-6:])
    assert "+00:00" in seen
    assert any(o.startswith("-") for o in seen)
    assert len(seen) >= 3
    assert render.bank_c_timestamp(D1, 7) == render.bank_c_timestamp(D1, 7)  # deterministic


def test_the_example_of_the_manual_is_reachable() -> None:
    # 2022-09-01T00:20Z written in a +02:00 branch reads 02:20 local
    for tx_id in range(1, 100):
        if render.bank_c_offset(tx_id)[0] == "+02:00":
            assert render.bank_c_timestamp(D1 + 20 * 60_000, tx_id) == "2022-09-01T02:20:00+02:00"
            return
    pytest.fail("no tx_id uses +02:00")


def test_accounts_are_branch_dash_account_with_a_branch_that_depends_on_the_account() -> None:
    a = render.bank_c_account("8000EBD30")
    branch, _, account = a.partition("-")
    assert account == "8000EBD30" and len(branch) == 4 and branch.isdigit()
    assert render.bank_c_account("8000EBD30") == a
    assert len({render.bank_c_account(f"ACC{i}").split("-")[0] for i in range(200)}) > 50


def test_all_seven_ibm_formats_have_a_spanish_method() -> None:
    assert set(render.BANK_C_METHODS) == set(render.BANK_A_FORMAT_NAMES)
    assert set(render.BANK_C_METHODS.values()) == {
        "TRANSFERENCIA", "CHEQUE", "TARJETA", "EFECTIVO", "CRIPTO", "ACH", "REINVERSION",
    }  # fmt: skip
    for fmt, spanish in render.BANK_C_METHODS.items():
        assert fields(render.render_bank_c(row(payment_format=fmt)))[10] == spanish


def test_receiving_currency_is_only_written_when_it_differs() -> None:
    same = fields(render.render_bank_c(row()))
    other = fields(render.render_bank_c(row(receiving_currency="EUR", amount_received_minor=5)))
    assert same[7] == "" and other[7] == "EUR" and other[9] == "USD"
    assert other[6] == "0,05"


def test_memos_are_deterministic_and_some_look_like_prompt_injection() -> None:
    memos = [render.bank_c_memo(i) for i in range(1, 5000)]
    assert memos == [render.bank_c_memo(i) for i in range(1, 5000)]
    injected = [m for m in memos if m in render.BANK_C_INJECTION_MEMOS]
    assert 10 < len(injected) < 200
    assert set(injected) == set(render.BANK_C_INJECTION_MEMOS)  # every one occurs
    assert any("ignore previous instructions" in m for m in render.BANK_C_INJECTION_MEMOS)


def test_a_memo_with_a_semicolon_or_quotes_survives_the_csv_quoting() -> None:
    for tx_id in range(1, 5000):
        memo = render.bank_c_memo(tx_id)
        if ";" in memo or '"' in memo:
            out = fields(render.render_bank_c(row(tx_id=tx_id)))
            assert len(out) == 12 and out[11] == memo
            return
    pytest.fail("no memo with a semicolon or a quote")


def test_the_label_never_appears_and_the_dispatch_knows_c() -> None:
    raw = render.render("C", row(is_laundering=1, split="test"))
    assert b"laundering" not in raw and b"split" not in raw
    assert raw == render.render_bank_c(row())  # extra keys in the lake row are ignored
    with pytest.raises(ValueError):
        render.render("D", row())
