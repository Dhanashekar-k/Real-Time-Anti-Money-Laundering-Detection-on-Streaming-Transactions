"""Alerts per 1,000 transactions on the validation window, per bank (M08 v2 drift rule 3).

    uv run python -m ops.drift_alert_baseline [--ds hi_small]     (needs the SSD)

The drift monitor judges alerts as a RATE (alerts per 1,000 scored transactions, +-50 %), not as a
count per day: the daily volume of this dataset swings from 207 k to 1.1 M rows, and a count follows
the volume. The baseline rate of a bank is its alerts on the validation window
(`config/thresholds_<ds>.yaml`, `alerts` of the mode) over its transactions in that window.

The window is the validation split's TIME range `[t1, t2)` (`results/M01/<ds>/split.json`), counted
by `event_ts_ms` and `owner_bank_id` only: the `split` column is not read. The total is compared
with the split's own `val_rows` (`results/M02/<ds>/train.json`); the difference is written.

Writes `results/M08/<ds>/drift_alert_rate_baseline.json`.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]


def rates(
    thresholds_doc: dict[str, Any], val_rows_by_bank: dict[str, int]
) -> dict[str, dict[str, Any]]:
    """Per bank and mode: threshold, validation alerts, validation rows, alerts per 1,000 rows."""
    out: dict[str, dict[str, Any]] = {}
    for bank, modes in thresholds_doc["banks"].items():
        rows = val_rows_by_bank[bank]
        out[bank] = {}
        for mode, block in modes.items():
            if not isinstance(block, dict) or "threshold" not in block:
                continue
            out[bank][mode] = {
                "threshold": block["threshold"],
                "alerts_on_validation": block["alerts"],
                "validation_rows": rows,
                "alerts_per_1k": 1000.0 * block["alerts"] / rows,
            }
    return out


def count_val_rows(ds: str, t1_ms: int, t2_ms: int) -> dict[str, int]:
    from batch.spark import common
    from stream.replayer import catalog as catalog_mod

    common.require_data_root()
    table = catalog_mod.load_raw_table(ds, catalog_mod.settings_from())
    arrow = table.scan(
        row_filter=f"event_ts_ms >= {t1_ms} AND event_ts_ms < {t2_ms}",
        selected_fields=("event_ts_ms", "owner_bank_id"),
    ).to_arrow()
    banks = arrow.column("owner_bank_id").to_pylist()
    return {b: banks.count(b) for b in sorted(set(banks))}


def main(argv: list[str] | None = None) -> int:
    from batch.spark import common

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    args = p.parse_args(argv)
    split = json.loads((ROOT / "results" / "M01" / args.ds / "split.json").read_text())
    train = json.loads((ROOT / "results" / "M02" / args.ds / "train.json").read_text())
    doc = yaml.safe_load((ROOT / "config" / f"thresholds_{args.ds}.yaml").read_text())
    by_bank = count_val_rows(args.ds, split["t1_ms"], split["t2_ms"])
    total = sum(by_bank.values())
    out = {
        "dataset": args.ds,
        "model_version": str(doc["meta"]["model_version"]),
        "window_ms": [split["t1_ms"], split["t2_ms"]],
        "validation_rows_by_bank": by_bank,
        "validation_rows_total_time_window": total,
        "validation_rows_split_column": train["data"]["val_rows"],
        "difference_vs_split_column": total - train["data"]["val_rows"],
        "banks": rates(doc, by_bank),
        **common.provenance(),
    }
    path = ROOT / "results" / "M08" / args.ds / "drift_alert_rate_baseline.json"
    common.write_json(path, out)
    print(
        json.dumps({"rows": by_bank, "diff": out["difference_vs_split_column"], "file": str(path)})
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
