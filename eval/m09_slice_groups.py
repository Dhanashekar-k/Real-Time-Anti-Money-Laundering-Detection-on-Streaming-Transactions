"""The group sizes the features job's slicing (D79) gives on a dataset, from the raw CSV.

    uv run python -m eval.m09_slice_groups --csv /path/to/HI-Large_Trans.csv \
        --skew /path/to/skew_diagnosis/skew_hi_large.json \
        --out results/M09/hi_large/slice_groups.json

DuckDB counts the legs per day of every account above `--hot-legs` (one pass over the CSV, 2 GB
memory limit); the per-account totals of the other accounts come from the skew file (the top-15
list written by the advisor's scan). The slice groups are then built the way
`batch.spark.features` builds them: slice k holds the account's legs from day
`floor((k * slice_ms - H) / DAY)` up to the end of the slice, H = `features.halo_ms(spec)`, and the
two extra transactions add at most 4 legs (2 legs each: a self-transfer has two). An account at or
under `--hot-legs` is one group. Memory: `--kb-per-leg` (default 2.1 = 1.77 output + 0.33 input,
from the advisor's `bench_hi_medium.json`) times the legs of the 4 largest groups, which is what
one 4-slot executor holds if it draws the 4 largest at once.
"""

import argparse
import json
from collections import defaultdict
from pathlib import Path
from typing import Any

from batch.spark import common, features
from features.spec import load_spec

DAY = 86_400_000
THRESHOLDS = (200_000, 500_000, 800_000)
EXTRA_LEGS = 4  # upper bound: two extra transactions of at most two legs


def per_day_legs(csv: str, accounts: list[str]) -> list[list[Any]]:
    """[account, epoch day, legs] for the given accounts (the raw CSV, `ts` as YYYY/MM/DD HH:MM)."""
    import duckdb

    con = duckdb.connect()
    con.execute("SET memory_limit='2000MB'; SET threads=4")
    columns = (
        "{'ts':'VARCHAR','fb':'VARCHAR','fa':'VARCHAR','tb':'VARCHAR','ta':'VARCHAR',"
        "'ar':'VARCHAR','rc':'VARCHAR','ap':'VARCHAR','pc':'VARCHAR','pf':'VARCHAR','lab':'VARCHAR'}"
    )
    src = f"read_csv('{csv}', header=true, auto_detect=false, parallel=true, columns={columns})"
    keys = ",".join(f"'{a}'" for a in accounts)
    return [
        list(r)
        for r in con.execute(
            f"""
        WITH x AS (SELECT date_diff('day', DATE '1970-01-01',
                                    strptime(substr(ts, 1, 10), '%Y/%m/%d')::DATE) AS d,
                          fb||':'||fa AS s, tb||':'||ta AS r FROM {src}),
        legs AS (SELECT d, s AS k FROM x WHERE s IN ({keys})
                 UNION ALL SELECT d, r FROM x WHERE r IN ({keys}))
        SELECT k, d, count(*) FROM legs GROUP BY k, d ORDER BY k, d"""
        ).fetchall()
    ]


def slice_groups(
    per_day: dict[str, dict[int, int]], slice_ms: int, halo_ms: int
) -> list[tuple[int, str]]:
    """(legs, label) of every slice group of the accounts (`slice_ms`: a whole number of days)."""
    if slice_ms % DAY:
        raise ValueError("this estimate needs slices of a whole number of days")
    slice_days = slice_ms // DAY
    out = []
    for account, days in per_day.items():
        for k in sorted({d // slice_days for d in days}):
            first = (k * slice_ms - halo_ms) // DAY
            last = (k + 1) * slice_days - 1
            legs = sum(days.get(d, 0) for d in range(first, last + 1)) + EXTRA_LEGS
            out.append((legs, f"{account} slice {k}"))
    return out


def summarise(
    per_day: dict[str, dict[int, int]],
    skew: dict[str, Any],
    hot_legs: int,
    slice_days: float,
    kb_per_leg: float,
) -> dict[str, Any]:
    spec = load_spec()
    halo = features.halo_ms(spec)
    slice_ms = round(slice_days * DAY)
    sliced = slice_groups(per_day, slice_ms, halo)
    cold = [(int(n), f"{a} (whole account)") for a, n in skew["top15"] if n <= hot_legs]
    groups = sorted(sliced + cold, reverse=True)
    top4 = sum(n for n, _ in groups[:4])
    return {
        "hot_legs": hot_legs,
        "slice_days": slice_days,
        "halo_days": halo / DAY,
        "sliced_accounts": len(per_day),
        "sliced_groups": len(sliced),
        "cold_groups_listed": f"{len(cold)} top-15 accounts at or under hot_legs",
        "groups_above": {
            str(t): {
                "sliced": sum(1 for n, _ in sliced if n > t),
                "cold": sum(1 for n, _ in cold if n > t),
            }
            for t in THRESHOLDS
        },
        "largest": [{"legs": n, "group": label} for n, label in groups[:6]],
        "largest_four_legs": top4,
        "kb_per_leg": kb_per_leg,
        "largest_four_gb": round(top4 * kb_per_leg / 1e6, 2),
        "own_legs_of_sliced_accounts": sum(sum(v.values()) for v in per_day.values()),
        "legs_in_sliced_groups": sum(n for n, _ in sliced),
        "extra_legs_per_group_upper_bound": EXTRA_LEGS,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--skew", type=Path, required=True, help="the advisor's skew_<ds>.json")
    parser.add_argument("--csv", help="the raw CSV (DuckDB counts the per-day legs)")
    parser.add_argument(
        "--per-day", type=Path, help="reuse a per-day file written by an earlier run"
    )
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--hot-legs", type=int, default=features.DEFAULT_HOT_LEGS)
    parser.add_argument("--slice-days", type=float, default=features.DEFAULT_SLICE_DAYS)
    parser.add_argument("--kb-per-leg", type=float, default=2.1)
    args = parser.parse_args(argv)
    skew = json.loads(args.skew.read_text())
    hot = [a for a, n in skew["top15"] if n > args.hot_legs]
    if args.per_day:
        rows = json.loads(args.per_day.read_text())["per_day"]
    elif args.csv:
        rows = per_day_legs(args.csv, hot)
        side = args.out.with_name(args.out.stem + "_per_day.json")
        side.write_text(json.dumps({"accounts": hot, "per_day": rows}))
    else:
        parser.error("give --csv or --per-day")
    per_day: dict[str, dict[int, int]] = defaultdict(dict)
    for account, day, n in rows:
        per_day[account][int(day)] = int(n)
    doc = {
        **common.provenance(),
        "skew_file": str(args.skew),
        "csv": args.csv,
        **summarise(dict(per_day), skew, args.hot_legs, args.slice_days, args.kb_per_leg),
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(doc, indent=2) + "\n")
    print(json.dumps({k: doc[k] for k in ("groups_above", "largest_four_legs", "largest_four_gb")}))


if __name__ == "__main__":
    main()
