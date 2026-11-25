"""Small helpers the M06 eval scripts share: the test-access log and the case database name."""

from __future__ import annotations

from datetime import UTC, datetime

from batch.spark import common


def case_db_name(ds: str) -> str:
    """The database that holds the eval's alerts and cases (not the live `aml`: a scored test period
    would put thousands of queued draft jobs into the outbox of the running stack)."""
    return f"aml_m06_{ds}"


def log_test_access(ds: str, reason: str, prov: dict) -> str:
    """Append one line to results/M02/<ds>/test_access_log.txt (the M02 evaluation's format)."""
    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    version = f"{prov['git_sha'][:7]}{'+dirty' if prov['git_dirty'] else ''}"
    line = f"{stamp} git={version} ds={ds} reason={reason}"
    log = common.ROOT / "results" / "M02" / ds / "test_access_log.txt"
    with log.open("a") as fh:
        fh.write(line + "\n")
    return line
