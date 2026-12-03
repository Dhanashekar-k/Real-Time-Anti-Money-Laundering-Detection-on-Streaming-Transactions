"""Read the first N rows of `aml_<ds>.raw_transactions` through the Glue catalog, from a laptop.

    AWS_PROFILE=stream-aml python -m stream.replayer.readcheck --ds hi_small --rows 1000

`make cloud-replayer-readcheck` runs this behind a banner and a `yes`. It only READS (Glue
GetTable/GetDatabase and S3 GETs under the warehouse) and sends nothing to Kafka: rows go through
the replayer's own day scan, ordering check and bank rendering into an in-memory sink. That is the
code path a replayer Job takes on EKS, so a pass means the Job's data access works with the same
catalog setting (credentials differ: a profile here, Pod Identity there).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from stream.replayer import catalog as catalog_mod
from stream.replayer.columns import SELECTED_FIELDS
from stream.replayer.replayer import ListSink, Pacer, _table_bounds, replay


def read_check(table: Any, rows: int) -> dict[str, Any]:
    """Replay the first `rows` messages of `table` into memory and describe what was read."""
    if rows <= 0:
        raise ValueError("rows must be positive")
    first_ts, last_ts = _table_bounds(table)
    sink = ListSink()
    summary = replay(
        table,
        sink,
        Pacer.asap(),
        lo_ms=first_ts,
        hi_ms=last_ts + 1,
        max_messages=rows,
    )
    if summary["total_messages"] != rows:
        raise RuntimeError(f"read {summary['total_messages']} rows, expected {rows}")
    return {
        "rows_read": summary["total_messages"],
        "messages_by_bank": summary["messages"],
        "first_tx_id": summary["first_tx_id"],
        "last_tx_id": summary["last_tx_id"],
        "day_slices_scanned": summary["slices"],
        "columns_read": list(SELECTED_FIELDS),
        "table_event_ts_ms": [first_ts, last_ts],
        "bytes_rendered": sum(len(m.value) for m in sink.messages),
    }


def main(argv: Sequence[str] | None = None) -> int:
    import json

    from batch.spark import common

    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ds", default="hi_small")
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--out-dir", type=Path)
    args = parser.parse_args(argv)

    settings = catalog_mod.settings_from("glue")
    table = catalog_mod.load_raw_table(args.ds, settings)
    result = read_check(table, args.rows)
    doc = {
        "dataset": args.ds,
        "catalog": "glue",
        "region": settings.region,
        "table": f"aml_{args.ds}.raw_transactions",
        "table_location": getattr(table, "location", lambda: None)(),
        **result,
        **common.provenance(),
    }
    out_dir = args.out_dir or common.ROOT / "results" / "M09" / args.ds
    path = out_dir / "replayer_readcheck.json"
    common.write_json(path, redact(doc))
    print(
        json.dumps({k: v for k, v in doc.items() if k != "table_location"}, indent=2, default=str)
    )
    print(f"-> {path}")
    return 0


def redact(doc: dict[str, Any]) -> dict[str, Any]:
    """The warehouse URI holds the account id (bucket name): it is not written to a record."""
    out = dict(doc)
    loc = out.get("table_location")
    if isinstance(loc, str):
        import re

        out["table_location"] = re.sub(
            r"stream-aml-glue-\d{12}", "stream-aml-glue-<account-id>", loc
        )
    return out


if __name__ == "__main__":
    raise SystemExit(main())
