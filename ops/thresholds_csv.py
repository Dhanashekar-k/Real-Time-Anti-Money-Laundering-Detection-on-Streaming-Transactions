"""The thresholds seed of the Postgres chart, made from a thresholds file (M14).

    python -m ops.thresholds_csv --file results/M10/hi_small/thresholds_owners3.json \\
        --version m10-owners3 --mode budget --active-from "2026-12-06 03:46:38.24169+00" \\
        --out infra/helm/postgres/files/bank_thresholds_owners3.csv

`infra/helm/postgres/files/bank_thresholds.csv` is an export of the local `bank_thresholds` table
(A and B, f1_optimal, model v3: Session A). Bank C has no row there, so a three-bank cluster
would raise no alert for C ("no threshold": by design). This writes the same CSV shape, plus its
`.sha256` (the seed Job checks it), from the file `make seed-thresholds` reads, so a local run and
a cluster seeded from it hold the same numbers. Nothing here reads a database; the values are the
file's, unrounded.
"""

from __future__ import annotations

import argparse
import hashlib
from pathlib import Path

import yaml

HEADER = "bank_id,threshold_version,model_version,threshold,approval_id,active_from"


def csv_text(doc: dict, *, version: str, mode: str, active_from: str) -> str:
    """One row per bank in the file, ordered by bank id, `approval_id` empty (initial values)."""
    model = str(doc["meta"]["model_version"])
    rows = [
        f"{bank},{version},{model},{float(block[mode]['threshold'])!r},,{active_from}"
        for bank, block in sorted(doc["banks"].items())
    ]
    return "\n".join([HEADER, *rows]) + "\n"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--file", type=Path, required=True)
    p.add_argument("--version", required=True)
    p.add_argument("--mode", choices=["f1_optimal", "budget"], required=True)
    p.add_argument("--active-from", required=True, help="a fixed timestamp, so the CSV is stable")
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args(argv)
    doc = yaml.safe_load(args.file.read_text())  # JSON is YAML
    text = csv_text(doc, version=args.version, mode=args.mode, active_from=args.active_from)
    args.out.write_text(text)
    digest = hashlib.sha256(text.encode()).hexdigest()
    args.out.with_name(args.out.name + ".sha256").write_text(f"{digest}  {args.out.name}\n")
    print(f"wrote {args.out} ({len(doc['banks'])} banks, {args.mode}, {args.version})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
