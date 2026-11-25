"""Bank thresholds served from the `bank_thresholds` table (M05 v2, D28), shared by the scorer
(the candidate rule needs the lowest one) and the alert service.

The YAML of M02 only SEEDS the table (`seed_from_yaml`, `approval_id` NULL). After that a new row
appears only by applying an approved change (M07, loop 4). The service reads the newest row per bank
whose `active_from` has passed, refreshed every 30 s; a refresh that fails keeps the last
thresholds that were read, and the first load failing is an error (an empty dict would mean "alert
on nothing").
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
REFRESH_S = 30.0


@dataclass(frozen=True)
class Threshold:
    value: float
    version: str
    # the model it was tuned for, read from a version like `hi_small-v3-f1_optimal`; None when the
    # string names none (then it applies to any model)
    model_version: str | None = None


_MODEL_IN_VERSION = re.compile(r"(?:^|-)v([0-9][0-9A-Za-z.]*)(?:-|$)")


def model_of(threshold_version: str) -> str | None:
    m = _MODEL_IN_VERSION.search(threshold_version)
    return m.group(1) if m and threshold_version != f"v{m.group(1)}" else None


class NoThresholds(RuntimeError):
    """The table has no usable row: refusing to run is safer than alerting on nothing."""


def load(pool: Any) -> dict[str, Threshold]:
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT DISTINCT ON (bank_id) bank_id, threshold, threshold_version "
            "FROM bank_thresholds WHERE active_from <= now() "
            "ORDER BY bank_id, active_from DESC, threshold_version DESC"
        ).fetchall()
    return {
        bank: Threshold(float(value), version, model_of(version)) for bank, value, version in rows
    }


class ThresholdProvider:
    def __init__(
        self,
        pool: Any,
        refresh_s: float = REFRESH_S,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.pool, self.refresh_s, self.clock = pool, refresh_s, clock
        self._cached: dict[str, Threshold] | None = None
        self._at = float("-inf")
        self.refresh_errors = 0

    def get(self) -> Mapping[str, Threshold]:
        now = self.clock()
        if self._cached is None or now - self._at >= self.refresh_s:
            try:
                fresh = load(self.pool)
                if not fresh:
                    raise NoThresholds("bank_thresholds has no row: run `make seed-thresholds`")
                self._cached = fresh
            except NoThresholds:
                if self._cached is None:
                    raise
                self.refresh_errors += 1
            except Exception:  # noqa: BLE001 - keep serving the last thresholds read
                if self._cached is None:
                    raise
                self.refresh_errors += 1
            self._at = now
        assert self._cached is not None
        return self._cached


def default_version(doc: Mapping[str, Any], mode: str) -> str:
    meta = doc["meta"]
    return f"{meta['dataset']}-v{meta['model_version']}-{mode}"


def seed_from_yaml(pool: Any, ds: str, *, mode: str, version: str | None = None) -> int:
    """Insert the M02 thresholds of `mode` ('f1_optimal' | 'budget') for each bank. Idempotent.

    Returns the number of rows inserted (0 on a repeat). `approval_id` stays NULL: these are the
    initial values, and the table says so.
    """
    if mode not in ("f1_optimal", "budget"):
        raise ValueError("mode must be f1_optimal or budget")
    doc = yaml.safe_load((ROOT / "config" / f"thresholds_{ds}.yaml").read_text())
    version = version or default_version(doc, mode)
    inserted = 0
    with pool.connection() as conn, conn.transaction():
        for bank, block in sorted(doc["banks"].items()):
            cur = conn.execute(
                "INSERT INTO bank_thresholds (bank_id, threshold_version, threshold, approval_id) "
                "VALUES (%s, %s, %s, NULL) ON CONFLICT (bank_id, threshold_version) DO NOTHING",
                (bank, version, float(block[mode]["threshold"])),
            )
            inserted += cur.rowcount
    return inserted


def main(argv: list[str] | None = None) -> int:
    """`python -m services.common.thresholds seed --ds hi_small [--mode f1_optimal]`."""
    import argparse

    from services.common import db

    p = argparse.ArgumentParser(description=main.__doc__.splitlines()[0])
    p.add_argument("command", choices=["seed"])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--mode", default="f1_optimal", choices=["f1_optimal", "budget"])
    p.add_argument("--dbname", default=None)
    args = p.parse_args(argv)
    pool = db.service_pool(dbname=args.dbname)
    try:
        n = seed_from_yaml(pool, args.ds, mode=args.mode)
        print(f"seeded {n} threshold row(s) from config/thresholds_{args.ds}.yaml ({args.mode})")
        for bank, t in sorted(load(pool).items()):
            print(f"  bank {bank}: {t.value:.6f} ({t.version})")
    finally:
        pool.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
