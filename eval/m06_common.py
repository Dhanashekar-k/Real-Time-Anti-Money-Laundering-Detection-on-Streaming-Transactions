"""Small helpers the M06 eval scripts share: the test-access log, the case database name, splits."""

from __future__ import annotations

from datetime import UTC, datetime

from batch.spark import common

SPLITS = ("test", "val")


def _check(split: str) -> None:
    if split not in SPLITS:
        raise ValueError(f"split must be one of {SPLITS}, not {split!r}")


def case_db_name(ds: str, split: str = "test") -> str:
    """The database that holds the eval's alerts and cases (not the live `aml`: a scored period
    would put thousands of queued draft jobs into the outbox of the running stack). The test period
    keeps `aml_m06_<ds>`; the validation period (smoke, prompt tuning) has `aml_m06_<ds>_val`."""
    _check(split)
    return f"aml_m06_{ds}" if split == "test" else f"aml_m06_{ds}_val"


def result_name(stem: str, split: str = "test") -> str:
    """results/M06/<ds>/<stem>.json for the test period, <stem>_val.json for the validation one."""
    _check(split)
    return f"{stem}.json" if split == "test" else f"{stem}_val.json"


def period_bounds_ms(split_doc: dict, split: str) -> tuple[int, int | None]:
    """[lo, hi) of `event_ts_ms` for the period: val is [t1, t2), test is [t2, end)."""
    _check(split)
    if split == "val":
        return int(split_doc["t1_ms"]), int(split_doc["t2_ms"])
    return int(split_doc["t2_ms"]), None


def log_test_access(ds: str, reason: str, prov: dict) -> str:
    """Append one line to results/M02/<ds>/test_access_log.txt (the M02 evaluation's format).
    Only the TEST period is logged there: reading the validation period is not a test access."""
    stamp = datetime.now(UTC).isoformat(timespec="seconds")
    version = f"{prov['git_sha'][:7]}{'+dirty' if prov['git_dirty'] else ''}"
    line = f"{stamp} git={version} ds={ds} reason={reason}"
    log = common.ROOT / "results" / "M02" / ds / "test_access_log.txt"
    with log.open("a") as fh:
        fh.write(line + "\n")
    return line
