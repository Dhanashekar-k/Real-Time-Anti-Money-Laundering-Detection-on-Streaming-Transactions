"""Row and laundering counts of a raw transactions CSV, straight from the file with DuckDB.

    uv run python -m eval.m09_source_counts --csv /path/to/HI-Large_Trans.csv --ds hi_large \
        --out results/M09/hi_large/source_counts.json

An independent check of the Glue ingest (M09): the Athena counts of `raw_transactions` must equal
these. Reads the 11 columns as text (the header repeats `Account`, so they are given by position),
counts data rows, rows whose `Is Laundering` is `1`, and rows whose label is neither `0` nor `1`
(or missing). Nothing here reads the Iceberg tables.
"""

import argparse
import json
import os
from pathlib import Path
from typing import Any

from batch.spark import common

COLUMNS = (
    "{'ts':'VARCHAR','fb':'VARCHAR','fa':'VARCHAR','tb':'VARCHAR','ta':'VARCHAR',"
    "'ar':'VARCHAR','rc':'VARCHAR','ap':'VARCHAR','pc':'VARCHAR','pf':'VARCHAR','lab':'VARCHAR'}"
)


def source_counts(csv: str) -> dict[str, int]:
    import duckdb

    con = duckdb.connect()
    con.execute("SET memory_limit='2000MB'; SET threads=4")
    src = f"read_csv('{csv}', header=true, auto_detect=false, parallel=true, columns={COLUMNS})"
    rows, laundering, malformed = con.execute(
        f"""SELECT count(*),
                   count(*) FILTER (WHERE lab = '1'),
                   count(*) FILTER (WHERE lab IS NULL OR lab NOT IN ('0', '1'))
            FROM {src}"""
    ).fetchone()
    return {"rows": rows, "laundering": laundering, "malformed_labels": malformed}


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--csv", required=True)
    parser.add_argument("--ds", required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    doc: dict[str, Any] = {
        **common.provenance(),
        "dataset": args.ds,
        "csv": args.csv,
        "csv_size_bytes": os.stat(args.csv).st_size,
        **source_counts(args.csv),
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(doc, indent=2) + "\n")
    print(json.dumps({k: doc[k] for k in ("rows", "laundering", "malformed_labels")}))


if __name__ == "__main__":
    main()
