"""Spark feature job (M02 step 8): `aml_<ds>.raw_transactions` -> `aml_<ds>.features_tx`.

    uv run python -m batch.spark.features --ds hi_small      (or: make features DS=hi_small)

The features are defined once, in `features/spec.yaml`, and computed by the same Python code the
tests use:
- account features: every transaction becomes an OUT leg on the sender and an IN leg on the
  receiver; `groupBy(account_key).applyInPandas(compute_account_legs)` runs the oracle
  (`features/reference.py`) once per account; the S row and the R row of a transaction are joined
  on `tx_id` and given the `s_` / `r_` prefix;
- tx features: expressed in Spark SQL (integer arithmetic, vocabulary codes), EXCEPT
  `log10_amount_paid_usd`, which goes through a pandas UDF that calls
  `features.tx_features.log10_feature` (the D42 rounding is never re-expressed in Spark SQL, and
  nothing here uses `round` or `bround`);
- columns come out in the order of the committed `features/feature_names_v1.txt`, which this job
  reads as the authority and refuses to run if it is stale.

Only the columns in `RAW_COLUMNS` are read from the raw table: the label (`is_laundering`), `split`
and the pattern data never enter this job (CLAUDE.md rule 2). The output table has no label.

A hot account used to be one group in one Python process (HI-Small's largest has 169,756
legs, HI-Medium's 1,083,821, HI-Large's 6,265,868; D36, D79), so the run time and the memory were
set by that group, not by the cluster, and on HI-Large the Python worker died on every attempt. An
account with more than `--hot-legs` legs (default 500,000) is therefore cut into time slices of
`--slice-days` days (default 2). The group of slice k is the account's legs from
`start_k = day_floor(s_k - W - 1 day)` to `e_k` (W = the largest default window, 72 h), plus the
legs of the account's first transaction and of the transaction that holds its last IN leg before
`start_k`; only the rows with a timestamp in [s_k, e_k) are kept. This is exact: apart from the
windows, the oracle keeps only `first_seen` and `last_in_ts` (and `hold_ms`, fixed at append time
from `last_in_ts`), and the extra legs set exactly those two values. D79 has the argument and the
measurements; `tests/integration/test_features_slices.py` checks it bit for bit. Every other
account keeps the one-group path, unchanged.
"""

import argparse
import functools
import os
import sys
import time
from pathlib import Path
from typing import Any

import pandas as pd
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from batch.spark import common
from features import expand, reference, tx_features
from features.spec import Spec, load_spec

RAW_COLUMNS = (
    "tx_id",
    "event_ts_ms",
    "sender_bank",
    "sender_key",
    "receiver_bank",
    "receiver_key",
    "amount_paid_usd_cents",
    "amount_received_usd_cents",
    "payment_currency",
    "receiving_currency",
    "payment_format",
    "owner_bank_id",
)
KEY_COLUMNS = ("tx_id", "event_ts_ms", "owner_bank_id")
_SPARK_TYPE = {"int64": "long", "object": "string", "float64": "double", "Int64": "long"}
_HOUR_MS = 3_600_000
_DAY_MS = 86_400_000
DEFAULT_HOT_LEGS = 500_000  # an account with more legs than this is cut into time slices
DEFAULT_SLICE_DAYS = 2.0


def get_session(
    app_name: str,
    catalog: bool = False,
    *,
    catalog_kind: str | None = None,
    warehouse: str | None = None,
) -> SparkSession:
    """Spark whose Python workers can `import features` (the repo root is on PYTHONPATH locally;
    on Glue the code ships with `--extra-py-files`)."""
    paths = [str(common.ROOT), os.environ.get("PYTHONPATH", "")]
    os.environ["PYTHONPATH"] = os.pathsep.join(p for p in paths if p)
    spark = common.get_spark(
        app_name, catalog=catalog, catalog_kind=catalog_kind, warehouse=warehouse
    )
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    return spark


@functools.lru_cache(maxsize=1)
def _worker_spec() -> Spec:
    return load_spec()


def load_feature_names(spec: Spec) -> list[str]:
    """The committed names file is the authority; refuse to run if it is stale."""
    path = expand.names_path(spec)
    if path.read_text() != expand.render(spec):
        raise RuntimeError(f"{path} is out of date: run `uv run python -m features.expand`")
    return path.read_text().split()


# --- account features ---------------------------------------------------------------------------


def legs_df(raw: DataFrame) -> DataFrame:
    """One OUT leg per transaction on the sender and one IN leg on the receiver."""
    common_cols = [
        "tx_id",
        "event_ts_ms",
        "payment_currency",
        "receiving_currency",
        "payment_format",
    ]
    out = raw.select(
        F.col("sender_key").alias("account_key"),
        F.lit("OUT").alias("direction"),
        F.col("receiver_key").alias("counterparty_key"),
        F.col("amount_paid_usd_cents").alias("amount_usd_cents"),
        *common_cols,
    )
    inn = raw.select(
        F.col("receiver_key").alias("account_key"),
        F.lit("IN").alias("direction"),
        F.col("sender_key").alias("counterparty_key"),
        F.col("amount_received_usd_cents").alias("amount_usd_cents"),
        *common_cols,
    )
    return out.unionByName(inn)


def _account_features(pdf: pd.DataFrame) -> pd.DataFrame:
    """Runs in a Python worker: the oracle on one account's legs."""
    return reference.compute_account_legs(pdf[list(reference.LEG_COLUMNS)], _worker_spec())


def _account_slice(legs: pd.DataFrame, slice_ms: int, slice_id: int, spec: Spec) -> pd.DataFrame:
    """The oracle on one slice group; only the rows whose own timestamp is in the slice come back.

    `legs` holds the slice's own legs, the look-back legs before it and the two extra transactions
    (see the module docstring). Raises if the output is not exactly one row per own leg.
    """
    stamps = legs["event_ts_ms"]
    own = (stamps // slice_ms) == slice_id
    own_ids = set(legs.loc[own, "tx_id"])
    n_own = int(own.sum())
    # both legs of a self-transfer share one timestamp, so they are in the same slice; check it
    if int(legs["tx_id"].isin(own_ids).sum()) != n_own:
        raise RuntimeError(f"slice {slice_id}: the legs of one transaction are in two slices")
    out = reference.compute_account_legs(legs, spec)
    out = out[out["tx_id"].isin(own_ids)]
    if len(out) != n_own:
        raise RuntimeError(f"slice {slice_id}: {len(out)} output rows for {n_own} own legs")
    if out.duplicated(["tx_id", "role"]).any():
        raise RuntimeError(f"slice {slice_id}: a (tx_id, role) appears twice")
    return out.reset_index(drop=True)


def _slice_features(pdf: pd.DataFrame) -> pd.DataFrame:
    """Runs in a Python worker: one slice of one hot account."""
    slice_ms = int(pdf["slice_ms"].iloc[0])
    slice_id = int(pdf["slice_id"].iloc[0])
    return _account_slice(pdf[list(reference.LEG_COLUMNS)], slice_ms, slice_id, _worker_spec())


def halo_ms(spec: Spec) -> int:
    """How far back a slice looks: the largest default window plus one day (never hard-coded)."""
    return max(spec.window_ms[w] for w in spec.default_windows) + _DAY_MS


def hot_accounts(legs: DataFrame, hot_legs: int) -> list[str]:
    """The accounts with more than `hot_legs` legs. One small Spark job, collected to the driver."""
    rows = legs.groupBy("account_key").count().where(F.col("count") > hot_legs).collect()
    return sorted(r["account_key"] for r in rows)


def _slice_plan(
    hot: DataFrame, slice_ms: int, spec: Spec
) -> tuple[list[tuple[str, int, int]], list[tuple[str, int, int, int]]]:
    """What each slice group needs besides its own and look-back legs, from ONE small Spark job.

    Returns `(pairs, extras)`: `pairs` are `(account, slice_id, start_day)` for every slice with
    at least one own leg (`start_day = floor((slice_id * slice_ms - H) / DAY)`, H = `halo_ms`);
    `extras` are `(account, slice_id, tx_id, start_ms)`: the account's first transaction and the
    transaction of its last IN leg before day `start_day` (by (event_ts_ms, tx_id), the oracle's
    order).
    """
    h = halo_ms(spec)
    summary = (
        hot.groupBy(
            "account_key",
            F.expr(f"event_ts_ms DIV {slice_ms}").alias("slice_id"),
            F.expr(f"event_ts_ms DIV {_DAY_MS}").alias("day"),
            "direction",
        )
        .agg(
            F.min(F.struct("event_ts_ms", "tx_id")).alias("lo"),
            F.max(F.struct("event_ts_ms", "tx_id")).alias("hi"),
        )
        .collect()
    )
    first: dict[str, tuple[int, int]] = {}
    in_days: dict[str, dict[int, tuple[int, int]]] = {}
    slices: dict[str, set[int]] = {}
    for r in summary:
        acct = r["account_key"]
        lo = (r["lo"]["event_ts_ms"], r["lo"]["tx_id"])
        if lo[0] < 0:
            raise ValueError("negative event_ts_ms: slicing assumes epoch milliseconds >= 0")
        first[acct] = min(first.get(acct, lo), lo)
        slices.setdefault(acct, set()).add(r["slice_id"])
        if r["direction"] == "IN":
            hi = (r["hi"]["event_ts_ms"], r["hi"]["tx_id"])
            days = in_days.setdefault(acct, {})
            days[r["day"]] = max(days.get(r["day"], hi), hi)
    pairs: list[tuple[str, int, int]] = []
    extras: list[tuple[str, int, int, int]] = []
    for acct, ids in slices.items():
        for k in sorted(ids):
            start_day = (k * slice_ms - h) // _DAY_MS  # floor, also below zero
            pairs.append((acct, k, start_day))
            wanted = {first[acct][1]}
            before = [m for d, m in in_days.get(acct, {}).items() if d < start_day]
            if before:
                wanted.add(max(before)[1])
            extras += [(acct, k, tx_id, start_day * _DAY_MS) for tx_id in sorted(wanted)]
    return pairs, extras


def sliced_legs_df(hot: DataFrame, slice_ms: int, spec: Spec) -> DataFrame:
    """The legs of the hot accounts, replicated into the slice groups they belong to.

    Adds `slice_id` and `slice_ms`; the group key is (`account_key`, `slice_id`). A leg on day d
    is in every slice k' from its own slice up to `((d + 1) * DAY + H - 1) DIV slice_ms` (that is
    `start_day(k') <= d`), provided the account has an own leg in k'; the extra transactions come
    on top when they are older than the look-back start.
    """
    h = halo_ms(spec)
    spark = hot.sparkSession
    pairs, extras = _slice_plan(hot, slice_ms, spec)
    pairs_df = spark.createDataFrame(
        [(a, k) for a, k, _ in pairs], "account_key string, slice_id long"
    )
    extras_df = spark.createDataFrame(
        extras, "account_key string, slice_id long, tx_id long, start_ms long"
    )
    k_max = F.expr(f"((event_ts_ms DIV {_DAY_MS} + 1) * {_DAY_MS} + {h} - 1) DIV {slice_ms}")
    spread = (
        hot.withColumn("slice_id", F.expr(f"event_ts_ms DIV {slice_ms}"))
        .withColumn("slice_id", F.explode(F.sequence(F.col("slice_id"), k_max)))
        .join(F.broadcast(pairs_df), ["account_key", "slice_id"])
        .withColumn("slice_ms", F.lit(slice_ms))
    )
    extra = (
        hot.join(F.broadcast(extras_df), ["account_key", "tx_id"])
        .where(F.col("event_ts_ms") < F.col("start_ms"))
        .withColumn("slice_ms", F.lit(slice_ms))
        .select(*spread.columns)
    )
    return spread.unionByName(extra)


def account_features_df(
    legs: DataFrame,
    spec: Spec,
    *,
    hot_legs: int | None = DEFAULT_HOT_LEGS,
    slice_days: float = DEFAULT_SLICE_DAYS,
) -> DataFrame:
    """The oracle's output for every leg: one group per account, except that an account with more
    than `hot_legs` legs (None = never) is cut into slices of `slice_days` days."""
    schema = ", ".join(f"{c} {_SPARK_TYPE[d]}" for c, d in reference.output_dtypes(spec).items())
    hot_keys = hot_accounts(legs, hot_legs) if hot_legs is not None else []
    if not hot_keys:
        return legs.groupBy("account_key").applyInPandas(_account_features, schema)
    slice_ms = round(slice_days * _DAY_MS)
    if slice_ms < _HOUR_MS:
        raise ValueError(f"slice_days={slice_days} is under one hour")
    hot_df = legs.sparkSession.createDataFrame([(k,) for k in hot_keys], "account_key string")
    cold = legs.join(F.broadcast(hot_df), "account_key", "left_anti")
    hot = legs.join(F.broadcast(hot_df), "account_key")
    sliced = sliced_legs_df(hot, slice_ms, spec)
    return (
        cold.groupBy("account_key")
        .applyInPandas(_account_features, schema)
        .unionByName(
            sliced.groupBy("account_key", "slice_id").applyInPandas(_slice_features, schema)
        )
    )


def join_roles(result: DataFrame, spec: Spec) -> DataFrame:
    """One row per transaction: the S row's columns as `s_*`, the R row's as `r_*`.

    One pass over `result` (it holds a Python UDF, so reading it twice, once per role, ran the
    oracle twice: 2 FlatMapGroupsInPandas nodes). A transaction needs exactly one S row and one R
    row; any other count is dropped here and caught by the row-count check of `quality_checks`.
    """
    role = F.col("role")
    aggs = []
    for r, prefix in (("S", "s_"), ("R", "r_")):
        aggs += [
            F.max(F.when(role == r, F.col(c))).alias(prefix + c)
            for c in reference.role_columns(spec, r)
        ]
        aggs.append(F.sum((role == r).cast("int")).alias(f"_n_{r}"))
    merged = result.groupBy("tx_id").agg(*aggs)
    return merged.where((F.col("_n_S") == 1) & (F.col("_n_R") == 1)).drop("_n_S", "_n_R")


# --- tx features --------------------------------------------------------------------------------


@F.pandas_udf(DoubleType())
def _log10_feature(cents: pd.Series) -> pd.Series:
    spec = _worker_spec()
    values = [tx_features.log10_feature(int(c), spec) for c in cents]
    return pd.Series(values, index=cents.index, dtype="float64")


def _code(col: Column, vocabulary: tuple[str, ...]) -> Column:
    pairs = [x for i, v in enumerate(vocabulary) for x in (F.lit(v), F.lit(i))]
    return F.element_at(F.create_map(*pairs), col).cast("long")  # unknown -> NULL, caught later


def tx_features_df(raw: DataFrame, spec: Spec) -> DataFrame:
    """`tx_id` plus the nine tx features, in spec order."""
    return raw.select(
        "tx_id",
        _log10_feature(F.col("amount_paid_usd_cents")).alias("log10_amount_paid_usd"),
        (F.col("payment_currency") != F.col("receiving_currency"))
        .cast("long")
        .alias("is_cross_currency"),
        _code(F.col("payment_format"), spec.payment_formats).alias("payment_format_code"),
        _code(F.col("payment_currency"), spec.currencies).alias("payment_currency_code"),
        _code(F.col("receiving_currency"), spec.currencies).alias("receiving_currency_code"),
        # integer arithmetic only (DIV), as in features/tx_features.py
        F.expr(f"(event_ts_ms DIV {_HOUR_MS}) % 24").cast("long").alias("hour_of_day"),
        F.expr(f"(event_ts_ms DIV {_DAY_MS} + 3) % 7").cast("long").alias("day_of_week"),
        (F.col("sender_bank") == F.col("receiver_bank")).cast("long").alias("same_bank"),
        (F.col("sender_key") == F.col("receiver_key")).cast("long").alias("self_transfer"),
    ).select("tx_id", *[c for c in _tx_names(spec)])


def _tx_names(spec: Spec) -> list[str]:
    return [n for t in spec.tx_features for n in expand.expand_template(t, spec)]


def raw_frame_from_rows(spark: SparkSession, rows: list[dict[str, Any]]) -> DataFrame:
    """A frame with the `RAW_COLUMNS` of the raw table from plain dicts (tests and slices)."""
    fields = [
        ("tx_id", "long"),
        ("event_ts_ms", "long"),
        ("sender_bank", "string"),
        ("sender_key", "string"),
        ("receiver_bank", "string"),
        ("receiver_key", "string"),
        ("amount_paid_usd_cents", "long"),
        ("amount_received_usd_cents", "long"),
        ("payment_currency", "string"),
        ("receiving_currency", "string"),
        ("payment_format", "string"),
    ]
    schema = ", ".join(f"{n} {t}" for n, t in fields)
    df = spark.createDataFrame([tuple(r[n] for n, _ in fields) for r in rows], schema)
    return df.withColumn("owner_bank_id", common.owner_bank_id_col(F.col("sender_bank")))


# --- the job --------------------------------------------------------------------------------


def compute_features(
    raw: DataFrame,
    spec: Spec,
    *,
    hot_legs: int | None = DEFAULT_HOT_LEGS,
    slice_days: float = DEFAULT_SLICE_DAYS,
) -> DataFrame:
    """`tx_id`, `event_ts_ms`, `owner_bank_id`, then the features in `feature_names_v<N>.txt` order.

    Only RAW_COLUMNS are used; any other column on `raw` (a label, `split`) is dropped first.
    `hot_legs` / `slice_days`: see the module docstring (`hot_legs=None` never slices). When some
    account is hot this runs one small Spark job to find it.
    """
    names = load_feature_names(spec)
    raw = raw.select(*RAW_COLUMNS)
    result = account_features_df(legs_df(raw), spec, hot_legs=hot_legs, slice_days=slice_days)
    keys = raw.select(*KEY_COLUMNS)
    df = keys.join(tx_features_df(raw, spec), "tx_id").join(join_roles(result, spec), "tx_id")
    return df.select(*KEY_COLUMNS, *names)


def quality_checks(df: DataFrame, n_expected: int) -> dict[str, Any]:
    """Row count, unique tx_id, nulls in the columns that must never be null, NaN anywhere."""
    dtypes = dict(df.dtypes)
    must_not_be_null = [c for c, t in dtypes.items() if t != "double"]
    aggs = [F.count("*").alias("_rows"), F.countDistinct("tx_id").alias("_distinct")]
    aggs += [F.sum(F.col(c).isNull().cast("int")).alias(f"null:{c}") for c in dtypes]
    aggs += [
        F.sum(F.isnan(c).cast("int")).alias(f"nan:{c}") for c, t in dtypes.items() if t == "double"
    ]
    row = df.agg(*aggs).first().asDict()
    null_counts = {c: int(row[f"null:{c}"] or 0) for c in dtypes}
    bad_nulls = {c: n for c, n in null_counts.items() if c in must_not_be_null and n}
    nan_counts = {k[4:]: int(v or 0) for k, v in row.items() if k.startswith("nan:")}
    out = {
        "rows": int(row["_rows"]),
        "distinct_tx_id": int(row["_distinct"]),
        "rows_expected": n_expected,
        "null_counts_nullable_columns": {
            c: n for c, n in null_counts.items() if c not in must_not_be_null
        },
        "unexpected_nulls": bad_nulls,
        "nan_cells": {c: n for c, n in nan_counts.items() if n},
    }
    if out["rows"] != n_expected or out["distinct_tx_id"] != n_expected:
        raise RuntimeError(f"row count mismatch: {out}")
    if bad_nulls or out["nan_cells"]:
        raise RuntimeError(f"unexpected NULL or NaN cells: {bad_nulls} {out['nan_cells']}")
    return out


def run(
    ds: str,
    results_dir: Path | str,
    *,
    namespace: str | None = None,
    catalog_kind: str | None = None,
    warehouse: str | None = None,
    hot_legs: int | None = DEFAULT_HOT_LEGS,
    slice_days: float = DEFAULT_SLICE_DAYS,
    target_namespace: str | None = None,
) -> dict[str, Any]:
    """`lake.<namespace>.raw_transactions` -> `lake.<namespace>.features_tx` (namespace defaults to
    aml_<ds>; `target_namespace` writes the features table elsewhere, for a scratch comparison).
    Catalog and warehouse default to AML_CATALOG / AML_WAREHOUSE (see common.py)."""
    common.require_data_root()
    spec = load_spec()
    namespace = namespace or f"aml_{ds}"
    spark = get_session(
        f"features-{ds}", catalog=True, catalog_kind=catalog_kind, warehouse=warehouse
    )
    try:
        source = f"lake.{namespace}.raw_transactions"
        target = f"lake.{target_namespace or namespace}.features_tx"
        if target_namespace and target_namespace != namespace:
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{target_namespace}")
        snapshot = spark.sql(
            f"SELECT snapshot_id FROM {source}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).first()[0]
        raw = spark.table(source)
        n_raw = raw.count()
        df = compute_features(raw, spec, hot_legs=hot_legs, slice_days=slice_days)
        # one snapshot only (D36's glob-read caveat): drop the old table, then create
        spark.sql(f"DROP TABLE IF EXISTS {target} PURGE")
        started = time.perf_counter()
        df.writeTo(target).using("iceberg").create()
        seconds = time.perf_counter() - started
        checks = quality_checks(spark.table(target), n_raw)
        conf = spark.sparkContext.getConf()
        doc = {
            "dataset": ds,
            **common.provenance(),
            "config": {
                "source": source,
                "source_snapshot_id": snapshot,
                "target": target,
                "runtime": common.runtime(),
                "warehouse": spark.conf.get("spark.sql.catalog.lake.warehouse", None),
                "spec_version": spec.spec_version,
                "fx_version_required": spec.fx_version_required,
                "n_features": len(load_feature_names(spec)),
                "spark_master": spark.sparkContext.master,
                "driver_memory": conf.get("spark.driver.memory"),
                "shuffle_partitions": conf.get("spark.sql.shuffle.partitions"),
                "hot_legs": hot_legs,
                "slice_days": slice_days,
                "python": sys.version.split()[0],
            },
            "write_seconds": round(seconds, 1),
            "checks": checks,
        }
        common.write_json(common.result_path(results_dir, ds, "features.json"), doc)
        return doc
    finally:
        spark.stop()


def smoke(n: int = 200) -> int:
    """The job's code path on a small synthetic table, with no lake and no catalog."""
    from features import synthetic

    spark = get_session("features-smoke")
    try:
        spec = load_spec()
        rows = synthetic.random_transactions(n, seed=1, n_accounts=8)
        return compute_features(raw_frame_from_rows(spark, rows), spec).count()
    finally:
        spark.stop()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--ds", choices=["hi_small", "hi_medium", "hi_large"])
    parser.add_argument("--smoke", action="store_true", help="tiny synthetic run, no lake")
    parser.add_argument("--namespace", help="Iceberg namespace (default: aml_<ds>)")
    parser.add_argument("--warehouse", help="warehouse URI (default: $AML_WAREHOUSE or the SSD)")
    parser.add_argument(
        "--target-namespace",
        help="write features_tx to this namespace instead (a scratch comparison); the source "
        "stays --namespace",
    )
    parser.add_argument("--catalog", choices=common.CATALOG_KINDS, help="default: $AML_CATALOG")
    parser.add_argument(
        "--hot-legs",
        type=int,
        default=DEFAULT_HOT_LEGS,
        help="an account with more legs than this is cut into time slices (default: %(default)s)",
    )
    parser.add_argument(
        "--slice-days",
        type=float,
        default=DEFAULT_SLICE_DAYS,
        help="length of a slice of a hot account, in days (default: %(default)s)",
    )
    parser.add_argument(
        "--results-dir",
        type=common.results_location,
        default=common.ROOT / "results" / "M02",
        help="a directory or an s3:// URI (the JSON is uploaded there)",
    )
    args = parser.parse_args(argv)
    if args.smoke:
        print(f"SMOKE_ROWS {smoke()}")
        return
    if not args.ds:
        parser.error("--ds is required unless --smoke")
    doc = run(
        args.ds,
        args.results_dir,
        namespace=args.namespace,
        catalog_kind=args.catalog,
        warehouse=args.warehouse,
        hot_legs=args.hot_legs,
        slice_days=args.slice_days,
        target_namespace=args.target_namespace,
    )
    print(
        f"{args.ds}: {doc['checks']['rows']:,} rows, {doc['config']['n_features']} features, "
        f"{doc['write_seconds']} s"
    )


if __name__ == "__main__":
    # Run through the importable module, not `__main__`: the functions shipped to the Python
    # workers are pickled by reference, and in a worker `__main__` is Spark's daemon, not this file.
    from batch.spark import features as _job

    _job.main()
