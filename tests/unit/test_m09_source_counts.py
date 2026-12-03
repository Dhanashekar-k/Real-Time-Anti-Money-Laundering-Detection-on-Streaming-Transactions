"""eval/m09_source_counts.py on a tiny CSV with the real header (two `Account` columns)."""

from pathlib import Path

import pytest

from eval import m09_source_counts

pytestmark = pytest.mark.unit

HEADER = (
    "Timestamp,From Bank,Account,To Bank,Account,Amount Received,Receiving Currency,"
    "Amount Paid,Payment Currency,Payment Format,Is Laundering\n"
)


def test_counts_rows_laundering_and_malformed_labels(tmp_path: Path) -> None:
    row = "2022/09/01 00:05,010,A1,020,B1,5.0,US Dollar,5.0,US Dollar,ACH,{}\n"
    csv = tmp_path / "t.csv"
    csv.write_text(HEADER + "".join(row.format(x) for x in ("0", "1", "1", "0", "x", "")))
    assert m09_source_counts.source_counts(str(csv)) == {
        "rows": 6,
        "laundering": 2,
        "malformed_labels": 2,
    }
