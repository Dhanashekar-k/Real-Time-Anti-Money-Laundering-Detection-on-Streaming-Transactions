"""The sample selection (M10 A2): fixed quotas, deterministic, every quirk present. Synthetic rows
stand in for the day's Bank C lines; no lake, no SSD."""

from typing import Any

import pytest

from ops import bank_c_sample as s
from stream.replayer import render

pytestmark = pytest.mark.unit

FORMATS = sorted(render.BANK_C_METHODS)
D1 = 1_661_990_400_000


def day_of_lines(n: int = 12_000) -> list[bytes]:
    out = []
    for i in range(1, n + 1):
        ccy = "USD" if i % 4 else "EUR"
        rec = ccy if i % 5 else "GBP"
        out.append(
            render.render_bank_c(
                {
                    "tx_id": i,
                    "event_ts_ms": D1 + i * 60_000,
                    "sender_bank": "10",
                    "sender_account": f"S{i % 97}",
                    "receiver_bank": "11",
                    "receiver_account": f"R{i % 89}",
                    "payment_currency": ccy,
                    "amount_paid_minor": 1000 + i,
                    "receiving_currency": rec,
                    "amount_received_minor": 900 + i,
                    "payment_format": FORMATS[i % 7] if i % 40 else "WIRE",
                }
            )
        )
    return out


def test_the_selection_has_every_quirk_and_exactly_n_rows_in_order() -> None:
    lines = day_of_lines()
    picked = s.select(lines, 1000)
    assert len(picked) == 1000 and len(set(picked)) == 1000
    positions = [lines.index(p) for p in picked[:50]]
    assert positions == sorted(positions)
    counts = s.quirk_counts(picked)
    assert s.check_guarantees(counts) == []
    assert set(counts["methods"]) == set(render.BANK_C_METHODS.values())
    assert counts["negative_offsets"] > 0 and counts["zero_offset_rows"] > 0
    assert counts["empty_receiving_currency"] >= 50
    assert counts["injection_style_memos"] >= len(render.BANK_C_INJECTION_MEMOS)


def test_the_selection_is_deterministic() -> None:
    lines = day_of_lines()
    assert s.select(lines, 1000) == s.select(lines, 1000)


def test_a_day_without_a_quirk_fails_loudly() -> None:
    lines = [ln for ln in day_of_lines() if b"CRIPTO" not in ln]
    with pytest.raises(RuntimeError, match="CRIPTO"):
        s.select(lines, 1000)
    with pytest.raises(ValueError, match="only"):
        s.select(lines[:10], 1000)


def test_check_guarantees_names_what_is_missing() -> None:
    counts: dict[str, Any] = s.quirk_counts(day_of_lines(300)[:40])
    assert s.check_guarantees(counts)  # 40 rows cannot hold every quirk


def test_the_first_full_test_day() -> None:
    split = {"t2_ms": 1_662_653_520_000}  # 2022-09-08T16:12Z
    assert s.first_full_test_day(split) == "2022-09-09"
    assert s.first_full_test_day({"t2_ms": 1_662_681_600_000}) == "2022-09-09"  # exactly midnight


def test_a_method_the_day_lacks_is_topped_up_from_other_days_and_the_file_stays_in_tx_order() -> (
    None
):
    day = [ln for ln in day_of_lines(12_000) if b"REINVERSION" not in ln]
    other = [ln for ln in day_of_lines(12_000) if b"REINVERSION" in ln][:100]
    picked = s.select(day, 1000, other)
    assert len(picked) == 1000
    assert s.quirk_counts(picked)["methods"]["REINVERSION"] == s.PER_METHOD
    ids = [int(s._fields(ln)[0]) for ln in picked]
    assert ids == sorted(ids)
    with pytest.raises(RuntimeError, match="REINVERSION"):
        s.select(day, 1000)  # without the extra rows it still fails loudly
