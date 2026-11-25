"""The timestamp renderer shared by the prompt's `ts` column and the validator's rule 6.

The module under test, `services/agent/timefmt.py`, is the owner's (commit 41c43dc).

A date or time in a draft is grounded only if it matches a string rendered from the evidence, so
the evidence layer, the prompt and the validator must all format event time the same way:
'YYYY-MM-DD HH:MM' in UTC, minute resolution (the tx_id tells two transactions of one minute apart).
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from services.agent import timefmt

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize(
    ("ms", "expected"),
    [
        (0, "1970-01-01 00:00"),
        (1662599700000, "2022-09-08 01:15"),
        (1662559500000, "2022-09-07 14:05"),
        (1662595199999, "2022-09-07 23:59"),  # 23:59:59.999 stays in its minute and day
        (1662595200000, "2022-09-08 00:00"),
        (-1, "1969-12-31 23:59"),
    ],
)
def test_render_ts_is_utc_minute_resolution(ms, expected):
    assert timefmt.format_ts(ms) == expected


def test_the_seconds_and_millis_are_dropped_not_rounded():
    base = 1662599700000  # 01:15:00.000
    assert timefmt.format_ts(base + 59_999) == "2022-09-08 01:15"
    assert timefmt.format_ts(base + 60_000) == "2022-09-08 01:16"


def test_the_shape_is_fixed_width():
    for ms in (0, 1662599700000, 4102444800000):
        assert re.fullmatch(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}", timefmt.format_ts(ms))


def test_the_date_and_time_tokens_are_the_two_halves_of_the_rendered_ts():
    for ms in (0, 1662599700000, 1662595199999, -1):
        date, time = timefmt.format_ts(ms).split(" ")
        assert timefmt.date_token(ms) == date
        assert timefmt.time_token(ms) == time


def test_the_module_imports_nothing_from_the_agent_package():
    """It is a leaf, so evidence, prompt and validator can all import it without a cycle."""
    tree = ast.parse((ROOT / "services" / "agent" / "timefmt.py").read_text())
    imported = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported += [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            imported.append(node.module or "")
    assert [m for m in imported if m.startswith("services")] == []
