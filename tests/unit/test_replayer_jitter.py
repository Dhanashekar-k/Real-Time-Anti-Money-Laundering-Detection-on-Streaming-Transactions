"""`--jitter-seed` (P2-B01.3): a deterministic spread of the emission inside each event minute.

Off by default and then the replayer is exactly what it was: the parity and restart harnesses build
their own replayer command lines, which carry no jitter, and their parser refuses the option.
"""

import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest

from stream.replayer.columns import SELECTED_FIELDS
from stream.replayer.replayer import (
    JITTER_WINDOW_MS,
    ListSink,
    Pacer,
    jitter_offset_ms,
    jitter_plan,
    replay,
)

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
DAY = 86_400_000
D1 = 1_661_990_400_000  # 2022-09-01T00:00:00Z


def _rows(n: int = 600, per_minute: int = 20) -> list[dict[str, Any]]:
    out = []
    for i in range(n):
        out.append(
            {
                "tx_id": i + 1,
                "event_ts_ms": D1 + (i // per_minute) * 60_000,  # Bank A has minute resolution
                "sender_bank": "10",
                "sender_account": f"S{i % 7}",
                "receiver_bank": "20",
                "receiver_account": "R",
                "payment_currency": "USD",
                "amount_paid_minor": 100 + i,
                "receiving_currency": "USD",
                "amount_received_minor": 100 + i,
                "payment_format": "ACH",
                "owner_bank_id": "A" if i % 3 else "B",
            }
        )
    return out


class FakeTable:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        cols = {name: [r[name] for r in rows] for name in SELECTED_FIELDS}
        cols["is_laundering"] = [1] * len(rows)
        cols["split"] = ["test"] * len(rows)
        self.table = pa.table(cols)

    def scan(self, row_filter: str, selected_fields: tuple[str, ...]) -> Any:
        found = re.search(r"event_ts_ms >= (\d+) AND event_ts_ms < (\d+)", row_filter)
        assert found, row_filter
        lo, hi = int(found[1]), int(found[2])
        ts = self.table.column("event_ts_ms").to_pylist()
        keep = [i for i, t in enumerate(ts) if lo <= t < hi]
        picked = self.table.take(pa.array(keep, type=pa.int64())).select(list(selected_fields))
        return type("Scan", (), {"to_arrow": staticmethod(lambda: picked)})()


def _emit(rows: list[dict[str, Any]], **kwargs: Any) -> list[tuple[str, bytes, bytes]]:
    sink = ListSink()
    replay(
        FakeTable(rows), sink, Pacer.asap(), lo_ms=D1, hi_ms=D1 + DAY, banks=("A", "B"),
        now_ms=lambda: 1_700_000_000_123, **kwargs,
    )  # fmt: skip
    return [(m.topic, m.key, m.value) for m in sink.messages]


# --- the plan: a pure function ----------------------------------------------------------------


def test_the_offset_is_deterministic_and_inside_the_minute() -> None:
    assert jitter_offset_ms(7, 12345) == jitter_offset_ms(7, 12345)
    offsets = [jitter_offset_ms(7, t) for t in range(2000)]
    assert all(0 <= o < JITTER_WINDOW_MS for o in offsets)
    assert len(set(offsets)) > 1900  # a spread, not a constant


def test_a_different_seed_gives_a_different_spread() -> None:
    a = [jitter_offset_ms(1, t) for t in range(200)]
    b = [jitter_offset_ms(2, t) for t in range(200)]
    assert a != b


def test_the_plan_is_a_permutation_that_never_leaves_its_minute() -> None:
    ts = [D1 + (i // 20) * 60_000 + (i % 20) for i in range(200)]
    ids = list(range(1, 201))
    order, pace_ts = jitter_plan(ts, ids, seed=3)
    assert sorted(order) == list(range(200))
    assert order != list(range(200))  # the spread did something
    minutes = [ts[i] // 60_000 for i in order]
    assert minutes == sorted(minutes)  # minute by minute: the minutes keep their order
    assert all(pace_ts[i] // 60_000 == ts[i] // 60_000 for i in range(200))
    along = [pace_ts[i] for i in order]
    assert along == sorted(along)  # the pacer never has to go back in time


def test_the_same_seed_gives_the_same_plan() -> None:
    ts = [D1 + (i // 20) * 60_000 for i in range(100)]
    ids = list(range(1, 101))
    assert jitter_plan(ts, ids, seed=9) == jitter_plan(ts, ids, seed=9)
    assert jitter_plan(ts, ids, seed=9) != jitter_plan(ts, ids, seed=10)


# --- the replay -------------------------------------------------------------------------------


def test_default_behaviour_is_unchanged() -> None:
    rows = _rows()
    assert _emit(rows) == _emit(rows, jitter_seed=None)
    from stream.replayer import render

    expected = [(
        "bank_a.raw" if r["owner_bank_id"] == "A" else "bank_b.raw",
        b"10:" + r["sender_account"].encode(),
        render.render(r["owner_bank_id"], r),
    ) for r in rows]  # fmt: skip
    assert _emit(rows) == expected  # tx_id order, as before


def test_the_same_seed_gives_the_same_emission_and_another_seed_another() -> None:
    rows = _rows()
    a1, a2 = _emit(rows, jitter_seed=5), _emit(rows, jitter_seed=5)
    assert a1 == a2
    assert a1 != _emit(rows, jitter_seed=6)


def test_a_jittered_replay_emits_the_same_records_reordered_inside_their_minute() -> None:
    rows = _rows()
    plain, spread = _emit(rows), _emit(rows, jitter_seed=5)
    assert sorted(plain) == sorted(spread)  # nothing lost, nothing added
    assert plain != spread
    # order across minutes is kept: the i-th block of 20 holds the same records in both
    for start in range(0, len(rows), 20):
        assert sorted(plain[start : start + 20]) == sorted(spread[start : start + 20])


def test_the_pacer_is_given_the_jittered_time_not_the_event_time() -> None:
    rows = _rows(n=40)
    seen: list[int] = []

    class Recording(Pacer):
        def wait(self, event_ts_ms: int) -> None:
            seen.append(event_ts_ms)

    sink = ListSink()
    replay(
        FakeTable(rows), sink, Recording("asap", None, lambda: 0.0, lambda s: None),
        lo_ms=D1, hi_ms=D1 + DAY, banks=("A", "B"), jitter_seed=5,
    )  # fmt: skip
    assert seen == sorted(seen)
    assert seen != sorted(r["event_ts_ms"] for r in rows)
    assert all(t // 60_000 in (D1 // 60_000, D1 // 60_000 + 1) for t in seen)


def test_max_messages_takes_a_prefix_of_the_jittered_emission() -> None:
    rows = _rows()
    full = _emit(rows, jitter_seed=5)
    assert _emit(rows, jitter_seed=5, max_messages=37) == full[:37]


# --- parity stays exact -----------------------------------------------------------------------


def test_the_parity_target_refuses_the_option() -> None:
    out = subprocess.run(
        [sys.executable, str(ROOT / "tests" / "parity" / "run_parity.py"), "--jitter-seed", "1"],
        cwd=ROOT, capture_output=True, text=True, timeout=120, check=False,
    )  # fmt: skip
    assert out.returncode == 2
    assert "unrecognized arguments" in out.stderr and "jitter" in out.stderr


def test_the_restart_target_refuses_the_option() -> None:
    out = subprocess.run(
        [sys.executable, str(ROOT / "tests" / "parity" / "run_restart.py"), "--jitter-seed", "1"],
        cwd=ROOT, capture_output=True, text=True, timeout=120, check=False,
    )  # fmt: skip
    assert out.returncode == 2
    assert "unrecognized arguments" in out.stderr


def test_the_parity_ingest_builds_its_replayer_command_without_jitter() -> None:
    text = (ROOT / "ops" / "scratch.py").read_text()
    assert "jitter" not in text
    from ops.scratch import pace_args

    for pacing in ("asap", "rate:60000", "speedup:1440"):
        assert not any("jitter" in a for a in pace_args(pacing))
