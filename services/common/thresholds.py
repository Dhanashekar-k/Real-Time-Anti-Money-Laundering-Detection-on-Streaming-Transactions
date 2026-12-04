"""Bank thresholds served from the `bank_thresholds` table (M05 v2, D28), shared by the scorer
(the candidate rule needs the lowest one) and the alert service.

The YAML of M02 only SEEDS the table (`seed_from_yaml`, `approval_id` NULL). After that a new row
appears only by applying an approved change (M07, loop 4). The service reads the newest row per bank
whose `active_from` has passed, refreshed every 30 s; a refresh that fails keeps the last
thresholds that were read, and the first load failing is an error (an empty dict would mean "alert
on nothing").
"""

from __future__ import annotations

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
    # the model it was tuned for: the column `bank_thresholds.model_version` (contract 2.1, D60),
    # never parsed from the version string, and never absent
    model_version: str


class NoThresholds(RuntimeError):
    """The table has no usable row: refusing to run is safer than alerting on nothing."""


def load(pool: Any) -> dict[str, Threshold]:
    with pool.connection() as conn:
        rows = conn.execute(
            "SELECT DISTINCT ON (bank_id) bank_id, threshold, threshold_version, model_version "
            "FROM bank_thresholds WHERE active_from <= now() "
            "ORDER BY bank_id, active_from DESC, threshold_version DESC"
        ).fetchall()
    return {bank: Threshold(float(value), version, model) for bank, value, version, model in rows}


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
    """`<dataset>-v<model>-<mode>`, plus `-<variant>` when the file says which variant it is (a
    file made for another bank split must not reuse the version of the one already seeded: the
    insert ignores a repeated (bank, version))."""
    meta = doc["meta"]
    variant = f"-{meta['variant']}" if meta.get("variant") else ""
    return f"{meta['dataset']}-v{meta['model_version']}-{mode}{variant}"


def seed_from_yaml(
    pool: Any, ds: str, *, mode: str, version: str | None = None, path: Path | None = None
) -> int:
    """Insert the thresholds of `mode` ('f1_optimal' | 'budget') for each bank. Idempotent.

    Reads `config/thresholds_<ds>.yaml`, or `path` (YAML or JSON in the same shape: `meta` and
    `banks.<id>.<mode>.threshold`; a bank in the file that the platform does not serve yet is
    simply seeded, which is how a new bank gets its first threshold). Returns the number of rows
    inserted (0 on a repeat). `approval_id` stays NULL: these are the initial values, and the
    table says so.
    """
    if mode not in ("f1_optimal", "budget"):
        raise ValueError("mode must be f1_optimal or budget")
    source = path or ROOT / "config" / f"thresholds_{ds}.yaml"
    doc = yaml.safe_load(Path(source).read_text())
    version = version or default_version(doc, mode)
    inserted = 0
    with pool.connection() as conn, conn.transaction():
        for bank, block in sorted(doc["banks"].items()):
            cur = conn.execute(
                "INSERT INTO bank_thresholds "
                "(bank_id, threshold_version, model_version, threshold, approval_id) "
                "VALUES (%s, %s, %s, %s, NULL) ON CONFLICT (bank_id, threshold_version) DO NOTHING",
                (bank, version, str(doc["meta"]["model_version"]), float(block[mode]["threshold"])),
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
    p.add_argument("--file", type=Path, help="thresholds in the same shape (default: config/)")
    p.add_argument("--version", help="threshold_version to write (default: from the file's meta)")
    args = p.parse_args(argv)
    pool = db.service_pool(dbname=args.dbname)
    try:
        n = seed_from_yaml(pool, args.ds, mode=args.mode, version=args.version, path=args.file)
        where = args.file or f"config/thresholds_{args.ds}.yaml"
        print(f"seeded {n} threshold row(s) from {where} ({args.mode})")
        for bank, t in sorted(load(pool).items()):
            print(f"  bank {bank}: {t.value:.6f} ({t.version})")
    finally:
        pool.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
