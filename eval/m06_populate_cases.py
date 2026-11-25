"""M06 step 9: alerts and cases for the hi_small TEST period, by offline scoring (D61).

    uv run python -m eval.m06_populate_cases --ds hi_small [--split test|val] [--recreate]

The live replay of the test period needs warmed Flink state that this laptop does not sustain
(D59), so the cases are produced the batch way: Spark's `features_tx` (the training-time values;
the M04 parity run shows the streaming vectors equal them bit for bit) scored by the attested
champion with the scorer's own `score_batch`, then written through the alert service's own
`process_batch` into a SEPARATE database (`aml_m06_<ds>`), so a scored test period does not put
thousands of queued draft jobs into the live outbox. The alerts then carry the stored vectors and
SHAP top-5 the agent's profiles and prompt need.

Proof written to results/M06/<ds>/offline_volume.json: the alert set in Postgres equals the set of
an independent `booster.predict` on trees 0..best_iteration at the YAML thresholds (by tx_id, not
by count). Reading the test period is logged in results/M02/<ds>/test_access_log.txt.

`--split val` does the same for the VALIDATION period [t1, t2) into `aml_m06_<ds>_val` and writes
`offline_volume_val.json`: the smoke and any prompt tuning use those cases, so the test period stays
a clean hold-out. It is not a test access and is not logged there. Caution: the champion's early
stopping and the F1-optimal thresholds were chosen on this period, so its alert counts are
optimistic; it is for prompt work, never for a reported number.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

CHUNK = 100_000


def offline_alert_ids(
    bundle: Any, rows: Sequence[dict[str, Any]], thr_by_bank: Mapping[str, float]
) -> list[int]:
    """tx_ids at or above their bank's threshold by the booster's OWN predict on trees 0..best
    (not `score_batch`): the independent side of the equality proof."""
    import numpy as np
    import xgboost as xgb

    from services.scorer import core

    if not rows:
        return []
    d = xgb.DMatrix(
        core.matrix(rows, len(bundle.feature_names)),
        feature_names=bundle.feature_names,
        missing=np.nan,
    )
    scores = bundle.booster.predict(d, iteration_range=bundle.iteration_range)
    return [
        r["tx_id"]
        for r, s in zip(rows, scores, strict=True)
        if float(s) >= thr_by_bank[r["bank_id"]]
    ]


def populate_chunk(
    pool: Any, bundle: Any, rows: Sequence[dict[str, Any]], thresholds: Mapping[str, Any],
    now_ms: int,
) -> Any:  # fmt: skip
    """Score `rows` with the scorer's code and insert through the alert service's insert path."""
    from services.alerts import core as alerts
    from services.scorer import core as scorer

    scores = scorer.score_batch(bundle, rows, {b: t.value for b, t in thresholds.items()}, now_ms)
    names = {bundle.spec_version: list(bundle.feature_names)}
    with pool.connection() as conn, conn.transaction():
        return alerts.process_batch(conn, scores, thresholds, names, now_ms)


def create_case_database(name: str, *, recreate: bool) -> None:
    """Create `name` and apply the contract schema (as the superuser, like the compose init)."""
    import psycopg
    from psycopg import sql

    from batch.spark import common

    pw = os.environ.get("AML_PG_PASSWORD", "postgres")

    def admin(db: str) -> psycopg.Connection:
        return psycopg.connect(
            host="localhost", port=5432, dbname=db, user="postgres", password=pw, autocommit=True
        )

    with admin("postgres") as conn:
        exists = conn.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone()
        if exists and not recreate:
            raise SystemExit(f"database {name} exists: pass --recreate to drop and rebuild it")
        if exists:
            conn.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    with admin(name) as conn:
        conn.execute((common.ROOT / "contracts" / "postgres_schema.sql").read_text())


def period_range(ds: str, lo_ms: int, hi_ms: int | None) -> tuple[int, int]:
    """[lo, hi) of the tx_ids with lo_ms <= `event_ts_ms` (< hi_ms when given). tx_id follows
    (event_ts_ms, source row), so a time range is a contiguous tx_id range (checked)."""
    from pyiceberg.catalog.sql import SqlCatalog

    from batch.spark import common

    cat = SqlCatalog("lake", uri=common.pyiceberg_uri(), warehouse=f"file://{common.WAREHOUSE}")
    flt = f"event_ts_ms >= {lo_ms}" + (f" AND event_ts_ms < {hi_ms}" if hi_ms is not None else "")
    ids = (
        cat.load_table(f"aml_{ds}.raw_transactions")
        .scan(row_filter=flt, selected_fields=("tx_id",))
        .to_arrow()["tx_id"]
        .to_pylist()
    )
    lo, hi = min(ids), max(ids) + 1
    if hi - lo != len(ids):
        raise SystemExit(f"the period tx_ids are not contiguous: {len(ids)} rows in [{lo}, {hi})")
    return lo, hi


def main(argv: list[str] | None = None) -> int:
    import mlflow
    import yaml

    from batch.spark import common
    from eval import m05_feed, m06_common
    from eval.m05_offline_volume import compare_sets
    from ml import registry
    from services.common import db, provenance, settings, thresholds
    from services.scorer.main import feature_names_for, mlflow_registry

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--split", choices=m06_common.SPLITS, default="test")
    p.add_argument("--recreate", action="store_true", help="drop and rebuild the case database")
    p.add_argument("--allow-dirty", action="store_true")
    args = p.parse_args(argv)
    common.require_data_root()
    prov = common.provenance()  # taken NOW: later edits of the tree must not change what it says
    if prov["git_dirty"] and not args.allow_dirty:
        p.error("the working tree has uncommitted code changes: commit, or --allow-dirty")

    split = json.loads((common.ROOT / "results" / "M01" / args.ds / "split.json").read_text())
    thr_doc = yaml.safe_load((common.ROOT / "config" / f"thresholds_{args.ds}.yaml").read_text())
    thr_yaml = {b: float(v["f1_optimal"]["threshold"]) for b, v in thr_doc["banks"].items()}
    mlflow.set_tracking_uri(settings.MLFLOW_URI)
    version = registry.resolve_version(mlflow.MlflowClient(), args.ds)
    _, load = mlflow_registry(registry.SCORER_ALIAS, settings.MLFLOW_URI, feature_names_for)
    attestation = provenance.attest(args.ds, version, settings.MLFLOW_URI)  # refuses a dirty model
    bundle = load(version)

    name = m06_common.case_db_name(args.ds, args.split)
    create_case_database(name, recreate=args.recreate)
    pool = db.service_pool(dbname=name)
    try:
        thresholds.seed_from_yaml(pool, args.ds, mode="f1_optimal")
        thr = thresholds.load(pool)
        if {b: t.value for b, t in thr.items()} != thr_yaml:
            raise SystemExit("the seeded thresholds differ from the YAML")
        if any(t.model_version != bundle.version for t in thr.values()):
            raise SystemExit("a threshold was tuned for another model than the champion")
        lo, hi = period_range(args.ds, *m06_common.period_bounds_ms(split, args.split))
        line = None
        if args.split == "test":
            line = m06_common.log_test_access(
                args.ds, f"M06 step 9: offline scoring of the test period tx_id [{lo}, {hi})", prov
            )
        now_ms = int(__import__("time").time() * 1000)
        offline_ids: list[int] = []
        totals: dict[str, int] = {}
        for a in range(lo, hi, CHUNK):
            rows = m05_feed.feature_rows(args.ds, a, min(a + CHUNK, hi), now_ms=now_ms)
            for r in rows:
                r["replay_emit_ts_ms"] = None  # never replayed: no latency is invented
            offline_ids += offline_alert_ids(bundle, rows, thr_yaml)
            res = populate_chunk(pool, bundle, rows, thr, now_ms)
            for k in (
                "alerts_created",
                "duplicates_suppressed",
                "below_threshold",
                "candidate_gap",
            ):
                totals[k] = totals.get(k, 0) + getattr(res, k)
            print(f"chunk from tx {a}: {totals}", flush=True)
        with pool.connection() as conn:
            db_ids = [r[0] for r in conn.execute("SELECT tx_id FROM alerts").fetchall()]
            counts = {
                t: conn.execute(f"SELECT count(*) FROM {t}").fetchone()[0]  # noqa: S608 - fixed
                for t in ("alerts", "cases", "case_jobs", "audit_log")
            }
            per_bank = dict(
                conn.execute("SELECT bank_id, count(*) FROM alerts GROUP BY 1").fetchall()
            )
    finally:
        pool.close()

    m02_alerts = None  # the M02 final evaluation counts the test period only
    if args.split == "test":
        metrics = json.loads(
            (common.ROOT / "results" / "M02" / args.ds / "metrics.json").read_text()
        )
        m02_alerts = metrics["at_f1_optimal_threshold"]["all_test"]["model"]["alerts"]
    doc = {
        **prov,
        "dataset": args.ds,
        "split": args.split,
        "database": name,
        "model_version": version,
        "attestation": attestation,
        "thresholds_f1_optimal": thr_yaml,
        f"{args.split}_tx_id_range": [lo, hi],
        f"{args.split}_rows_scored": hi - lo,
        "test_access_log_line": line,  # None for val: not a test access
        "offline_alerts": len(offline_ids),
        "postgres_alerts": len(db_ids),
        "equality": compare_sets(offline_ids, db_ids),
        "m02_final_eval_alerts_all_test": m02_alerts,
        "same_count_as_m02_final_eval": None if m02_alerts is None else len(db_ids) == m02_alerts,
        "table_counts": counts,
        "alerts_by_bank": per_bank,
        "populate_totals": totals,
        "note": (
            "Offline route (D61): features_tx scored by the attested champion with the scorer's "
            "score_batch, inserted by the alert service's process_batch into a separate database. "
            "The independent side is booster.predict on trees 0..best_iteration. Latency columns "
            "are NULL (never replayed); connector/features timestamps are the run's clock."
        ),
    }
    dst = (
        common.ROOT
        / "results"
        / "M06"
        / args.ds
        / m06_common.result_name("offline_volume", args.split)
    )
    common.write_json(dst, doc)
    print(json.dumps({k: doc[k] for k in ("offline_alerts", "postgres_alerts", "equality")}))
    print(f"wrote {dst}")
    return 0 if doc["equality"]["same_alert_set"] else 1


if __name__ == "__main__":
    sys.exit(main())
