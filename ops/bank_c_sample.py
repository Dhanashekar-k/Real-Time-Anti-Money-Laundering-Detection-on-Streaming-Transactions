"""The sample file Bank C (the customer) sends before onboarding: 1,000 rows of one test day.

    make bank-c-sample     # -> data/samples/bank_c_sample.csv + a counts file in results/M10/
    uv run python -m ops.bank_c_sample --ds hi_small [--day 2022-09-09] [--rows 1000]

The rows are one UTC day from the test period, replayed with `--owners 3` (D87 b) and rendered by
`stream.replayer.render.render_bank_c` (the customer's side of the wire). The label and the split
column are never read: the scan is the replayer's own allow-list. The file has the header line a
real customer file has; the stream does not.

HI-Small has no reinvestment (self-transfer) row after 2022-09-01, so no test day can contain all
seven payment methods. A method the chosen day lacks is topped up with the quota's worth of rows
from the earliest day that has it (counted in the result file as `topped_up`); the rest of the file
is the one test day.

The selection is fixed by the rule below, not by looking at the rows: every payment method, every
UTC offset the renderer uses, every injection-style memo and the empty receiving currency are
guaranteed (a stride over the day fills the rest), and the run fails if a quirk is missing. Prints
quirk COUNTS only, never a row. Nothing here writes a Bank C mapping.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
from collections import Counter
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from stream.replayer import render

ROOT = Path(__file__).resolve().parents[1]
SAMPLE_PATH = ROOT / "data" / "samples" / "bank_c_sample.csv"

PER_METHOD = 10  # at least this many rows of each payment method
PER_OFFSET = 10  # ... and of each UTC offset
PER_INJECTION = 2  # ... and of each injection-style memo
MIN_EMPTY_RECEIVING = 50
COL_TIME, COL_RECV_CCY, COL_METHOD, COL_MEMO = 1, 7, 10, 11


def _fields(line: bytes) -> list[str]:
    return next(csv.reader(io.StringIO(line.decode("utf-8")), delimiter=";"))


def _keys(line: bytes) -> dict[str, str]:
    f = _fields(line)
    return {"method": f[COL_METHOD], "offset": f[COL_TIME][-6:], "memo": f[COL_MEMO]}


def select(lines: Sequence[bytes], n: int = 1000, extra: Sequence[bytes] = ()) -> list[bytes]:
    """`n` of the day's Bank C lines, in transaction order: the quirk quotas first (rows spread
    evenly over those that meet each), then an even stride over the rest. A payment method the
    day does not have is taken from `extra` (other days' lines) instead."""
    if len(lines) < n:
        raise ValueError(f"only {len(lines)} Bank C rows in the day, need {n}")
    base = len(lines)
    lines = [*lines, *extra]
    keys = [_keys(line) for line in lines]
    chosen: set[int] = set()

    def take(label: str, wanted: int, matching: list[int]) -> None:
        if len(matching) < wanted:
            raise RuntimeError(f"quirk {label!r}: {len(matching)} rows in the day, need {wanted}")
        stride = len(matching) / wanted
        chosen.update(matching[int(i * stride)] for i in range(wanted))

    for method in sorted(render.BANK_C_METHODS.values()):
        found = [i for i in range(base) if keys[i]["method"] == method]
        if not found:  # the day has none of this method: use the other days' rows
            found = [i for i in range(base, len(lines)) if keys[i]["method"] == method]
        take(f"method {method}", PER_METHOD, found)
    for offset, _ in render.BANK_C_OFFSETS:
        take(
            f"offset {offset}", PER_OFFSET, [i for i in range(base) if keys[i]["offset"] == offset]
        )
    for memo in render.BANK_C_INJECTION_MEMOS:
        take("injection memo", PER_INJECTION, [i for i in range(base) if keys[i]["memo"] == memo])
    empty = [i for i in range(base) if _fields(lines[i])[COL_RECV_CCY] == ""]
    take("empty receiving currency", MIN_EMPTY_RECEIVING, empty)
    if len(chosen) > n:
        raise RuntimeError(f"the quirk quotas alone need {len(chosen)} rows, more than {n}")
    rest = [i for i in range(base) if i not in chosen]
    need = n - len(chosen)
    stride = len(rest) / need if need else 1
    chosen.update(rest[int(i * stride)] for i in range(need))
    assert len(chosen) == n
    return sorted((lines[i] for i in chosen), key=lambda line: int(_fields(line)[0]))


def quirk_counts(lines: Sequence[bytes]) -> dict[str, Any]:
    """Counts only. `memo_injection_style` counts rows whose memo is one of the renderer's."""
    methods: Counter[str] = Counter()
    offsets: Counter[str] = Counter()
    empty = injected = comma = dotted = branch = 0
    for line in lines:
        f = _fields(line)
        methods[f[COL_METHOD]] += 1
        offsets[f[COL_TIME][-6:]] += 1
        empty += f[COL_RECV_CCY] == ""
        injected += f[COL_MEMO] in render.BANK_C_INJECTION_MEMOS
        comma += "," in f[6] and "," in f[8]
        dotted += "." in f[6] or "." in f[8]
        branch += all(len(f[c].partition("-")[0]) == 4 for c in (3, 5))
    return {
        "rows": len(lines),
        "methods": dict(sorted(methods.items())),
        "utc_offsets": dict(sorted(offsets.items())),
        "negative_offsets": sum(n for o, n in offsets.items() if o.startswith("-")),
        "zero_offset_rows": offsets.get("+00:00", 0),
        "empty_receiving_currency": empty,
        "injection_style_memos": injected,
        "rows_with_decimal_comma": comma,
        "rows_with_a_thousands_dot": dotted,
        "rows_with_4_digit_branch": branch,
    }


def check_guarantees(counts: dict[str, Any]) -> list[str]:
    """What is missing from the sample (an empty list means every quirk is there)."""
    problems = []
    if set(counts["methods"]) != set(render.BANK_C_METHODS.values()):
        problems.append(f"methods: {sorted(counts['methods'])}")
    if (
        len(counts["utc_offsets"]) < 3
        or not counts["negative_offsets"]
        or not counts["zero_offset_rows"]
    ):
        problems.append(f"offsets: {counts['utc_offsets']}")
    if counts["empty_receiving_currency"] < MIN_EMPTY_RECEIVING:
        problems.append(f"empty receiving currency: {counts['empty_receiving_currency']}")
    if counts["injection_style_memos"] < len(render.BANK_C_INJECTION_MEMOS):
        problems.append(f"injection memos: {counts['injection_style_memos']}")
    if counts["rows_with_4_digit_branch"] != counts["rows"]:
        problems.append("a row without a 4-digit branch")
    return problems


def table_first_ts(table: Any) -> int:
    from stream.replayer.replayer import _table_bounds

    return _table_bounds(table)[0]


def first_full_test_day(split: dict[str, Any]) -> str:
    """The first UTC midnight at or after the end of the validation window (the test period)."""
    t2 = datetime.fromtimestamp(split["t2_ms"] / 1000, tz=UTC)
    day = t2.replace(hour=0, minute=0, second=0, microsecond=0)
    if day < t2:
        day += timedelta(days=1)
    return day.strftime("%Y-%m-%d")


def day_lines(table: Any, day: str) -> list[bytes]:
    from stream.replayer.replayer import ListSink, Pacer, parse_range, replay

    lo, hi = parse_range(
        day, (datetime.strptime(day, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")
    )
    assert lo is not None and hi is not None
    sink = ListSink()
    replay(table, sink, Pacer.asap(), lo_ms=lo, hi_ms=hi, banks=("C",), owners=3)
    return [m.value for m in sink.messages]


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common
    from stream.replayer import catalog as catalog_mod

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ds", default="hi_small")
    parser.add_argument("--day", help="a UTC date in the test period (default: the first full one)")
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--out", type=Path, default=SAMPLE_PATH)
    args = parser.parse_args(argv)

    common.require_data_root()
    split = json.loads((ROOT / "results" / "M01" / args.ds / "split.json").read_text())
    day = args.day or first_full_test_day(split)
    if (
        datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=UTC).timestamp() * 1000
        < split["t2_ms"] - 86_400_000
    ):
        raise SystemExit(f"{day} is not in the test period (it starts {split['t2_utc']})")
    table = catalog_mod.load_raw_table(args.ds, catalog_mod.settings_from())
    lines = day_lines(table, day)
    present = {_keys(line)["method"] for line in lines}
    extra: list[bytes] = []
    topped_up: dict[str, str] = {}
    missing = set(render.BANK_C_METHODS.values()) - present
    first_day = datetime.fromtimestamp(table_first_ts(table) / 1000, UTC)
    probe = first_day.replace(hour=0, minute=0, second=0, microsecond=0)
    while missing and probe.strftime("%Y-%m-%d") < day:
        name = probe.strftime("%Y-%m-%d")
        other = day_lines(table, name)
        for method in sorted(missing & {_keys(line)["method"] for line in other}):
            extra += [line for line in other if _keys(line)["method"] == method][: 10 * PER_METHOD]
            topped_up[method] = name
        missing -= set(topped_up)
        probe += timedelta(days=1)
    picked = select(lines, args.rows, extra)
    counts = quirk_counts(picked)
    problems = check_guarantees(counts)
    if problems:
        raise SystemExit("the sample is missing a quirk: " + "; ".join(problems))
    body = render.bank_c_header() + "\n" + "\n".join(line.decode("utf-8") for line in picked) + "\n"
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(body, encoding="utf-8")
    doc = {
        "check": "Bank C sample file (M10 A2): quirk counts only",
        "dataset": args.ds,
        "day": day,
        "owners": 3,
        "bank_c_rows_in_the_day": len(lines),
        "sample_path": str(args.out.relative_to(ROOT))
        if args.out.is_relative_to(ROOT)
        else str(args.out),
        "sample_sha256": hashlib.sha256(body.encode()).hexdigest(),
        "rule": {
            "per_method": PER_METHOD,
            "per_offset": PER_OFFSET,
            "per_injection_memo": PER_INJECTION,
            "min_empty_receiving_currency": MIN_EMPTY_RECEIVING,
            "rest": "even stride over the day's remaining Bank C rows",
        },
        "topped_up": {
            m: {"from_day": d, "rows": PER_METHOD, "why": "the method has no row on `day`"}
            for m, d in topped_up.items()
        },
        "quirks": counts,
        **common.provenance(),
    }
    out = ROOT / "results" / "M10" / args.ds / "bank_c_sample.json"
    common.write_json(out, doc)
    print(f"{args.out}: {counts['rows']} rows from {day} ({len(lines)} Bank C rows that day)")
    for key, value in counts.items():
        if key != "rows":
            print(f"  {key}: {value}")
    print(f"-> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
