"""Shared Spark helpers: session, Iceberg catalog, Spark-native money, exact row index, results.

The Spark money functions must give integers identical to `features/money.py` (tested on random
rows in tests/integration/test_money_spark_parity.py). They use integer arithmetic on
decimal(38,0) columns: decimal division would round by Spark's precision rules and could differ
from Python's exact Decimal in the last digit.
"""

import hashlib
import json
import os
import subprocess
import sys
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from features import money

ROOT = Path(__file__).resolve().parents[2]

# All big data lives under one root, on the external SSD (D37): raw files, the Iceberg warehouse and
# Spark's spill space. The Makefile exports the same default, so `make` and a bare `pytest` agree.
DEFAULT_DATA_ROOT = "/Volumes/Shekar_ssd/project_2"
DATA_ROOT = Path(os.environ.get("AML_DATA_ROOT") or DEFAULT_DATA_ROOT)
RAW_DIR = DATA_ROOT / "raw"
WAREHOUSE = DATA_ROOT / "warehouse"
SPILL_DIR = DATA_ROOT / "spill"
PG = "localhost:5432/iceberg_catalog"
PG_PASSWORD = os.environ.get("AML_PG_PASSWORD", "postgres")

# Pinned in docs/decisions.md (D-versions). iceberg-spark-runtime-3.5_2.12 = Spark 3.5 / Scala 2.12.
ICEBERG_PKG = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0"
POSTGRES_JDBC_PKG = "org.postgresql:postgresql:42.7.14"


class DataRootMissing(RuntimeError):
    """The big-data root (the external SSD) is not there."""


# --- where the job runs, and which Iceberg catalog it writes to ---------------------------------
# The job code is the same locally and on AWS Glue 5.1 (D23); only these settings differ:
#   AML_RUNTIME  local (default) | glue   -- glue: the session already exists, no SSD, no git
#   AML_CATALOG  jdbc (default)  | glue   -- Iceberg catalog `lake`: Postgres JDBC or AWS Glue
#   AML_WAREHOUSE                         -- warehouse URI; default file://$AML_DATA_ROOT/warehouse
# Each also has a CLI flag on the jobs (--catalog, --warehouse) that wins over the variable.

CATALOG_KINDS = ("jdbc", "glue")
# Settings that may change on a live session. Static ones (the catalog, extensions, jars) cannot,
# so on Glue they come from the job's own `--conf` (see `catalog_confs`).
RUNTIME_CONFS = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.legacy.timeParserPolicy": "CORRECTED",
}


def runtime() -> str:
    value = os.environ.get("AML_RUNTIME") or "local"
    if value not in ("local", "glue"):
        raise ValueError(f"AML_RUNTIME must be 'local' or 'glue', got {value!r}")
    return value


def is_remote(path: str | Path) -> bool:
    """True for an object-store URI (s3://, s3a://); `file://` and plain paths are local."""
    text = str(path)
    return "://" in text and not text.startswith("file://")


def catalog_confs(kind: str | None = None, warehouse: str | None = None) -> dict[str, str]:
    """Spark settings that define the Iceberg catalog `lake` (the name every job and test uses).

    `jdbc` is the local catalog in the compose Postgres; `glue` is the AWS Glue Data Catalog with
    S3FileIO. For Glue, pass these as the job's `--conf` (they are static, so the entrypoint cannot
    set them once the session exists). Unit-tested as text; the Glue branch has not run on AWS.
    """
    kind = kind or os.environ.get("AML_CATALOG") or "jdbc"
    if kind not in CATALOG_KINDS:
        raise ValueError(f"catalog must be one of {CATALOG_KINDS}, got {kind!r}")
    warehouse = warehouse or os.environ.get("AML_WAREHOUSE") or f"file://{WAREHOUSE}"
    prefix = "spark.sql.catalog.lake"
    confs = {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        prefix: "org.apache.iceberg.spark.SparkCatalog",
        f"{prefix}.warehouse": warehouse,
    }
    if kind == "jdbc":
        confs |= {
            f"{prefix}.catalog-impl": "org.apache.iceberg.jdbc.JdbcCatalog",
            f"{prefix}.uri": f"jdbc:postgresql://{PG}",
            f"{prefix}.jdbc.user": "postgres",
            f"{prefix}.jdbc.password": PG_PASSWORD,
        }
    else:
        confs |= {
            f"{prefix}.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
            f"{prefix}.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        }
    return confs


def require_data_root() -> Path:
    """Fail fast, with a clear message, if the SSD is not mounted. Nothing is created on the way.
    On Glue there is no SSD, so this is a no-op there."""
    if runtime() != "local":
        return DATA_ROOT
    if not DATA_ROOT.is_dir():
        raise DataRootMissing(
            f"SSD not mounted at {DATA_ROOT} (set AML_DATA_ROOT to use another location)"
        )
    return DATA_ROOT


DUCKDB_MEMORY_LIMIT = os.environ.get("AML_DUCKDB_MEMORY") or "6GB"


def duckdb_connection(spill_dir: Path | None = None, memory_limit: str | None = None) -> Any:
    """A DuckDB connection with UTC time, a memory cap and its spill files on the SSD.

    DuckDB's default spill directory is the current directory (the Mac disk); sorting or joining
    tens of millions of rows can write gigabytes there. The default here is
    `$AML_DATA_ROOT/spill/duckdb`, and the SSD must be mounted. Pass `spill_dir` in tests.
    """
    import duckdb

    if spill_dir is None:
        require_data_root()
        spill_dir = SPILL_DIR / "duckdb"
    spill_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(f"SET memory_limit='{memory_limit or DUCKDB_MEMORY_LIMIT}'")
    con.execute(f"SET temp_directory='{spill_dir}'")
    return con


def pyiceberg_uri() -> str:
    return f"postgresql+psycopg2://postgres:{PG_PASSWORD}@{PG}"


def get_spark(
    app_name: str,
    *,
    catalog: bool = True,
    max_partition_bytes: int | None = None,
    catalog_kind: str | None = None,
    warehouse: str | None = None,
) -> SparkSession:
    """Local Spark, UTC, with the Iceberg catalog `lake` (default: JDBC in the compose Postgres)
    unless disabled. `catalog_kind` / `warehouse` override AML_CATALOG / AML_WAREHOUSE.

    `AML_SPARK_DRIVER_MEMORY` (default 4g) must be set before the first session: HI-Medium wants
    8g to 12g. Spill space goes to $AML_DATA_ROOT/spill (the SSD), not /tmp. Raises
    `DataRootMissing` if the SSD is not mounted.

    With AML_RUNTIME=glue the session already exists (Glue made it from the job's `--conf`, which
    holds the jars, the catalog and the master), so this only returns it and sets the settings
    that can still change.
    """
    if runtime() == "glue":
        spark = SparkSession.builder.appName(app_name).getOrCreate()
        for key, value in RUNTIME_CONFS.items():
            spark.conf.set(key, value)
        # The job's own `--conf spark.sql.shuffle.partitions=...` (Terraform) is the setting on
        # Glue; only an explicit AML_SPARK_SHUFFLE overrides it. (A fixed 32 here gave the HI-Large
        # features write giant tasks and an executor died.)
        if "AML_SPARK_SHUFFLE" in os.environ:
            spark.conf.set("spark.sql.shuffle.partitions", os.environ["AML_SPARK_SHUFFLE"])
        return spark
    os.environ["PYSPARK_PYTHON"] = sys.executable
    require_data_root()
    scratch = SPILL_DIR
    scratch.mkdir(parents=True, exist_ok=True)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("AML_SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.environ.get("AML_SPARK_DRIVER_MEMORY", "4g"))
        .config("spark.local.dir", str(scratch))
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.sql.shuffle.partitions", os.environ.get("AML_SPARK_SHUFFLE", "32"))
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.enabled", "false")
    )
    if max_partition_bytes is not None:
        builder = builder.config("spark.sql.files.maxPartitionBytes", str(max_partition_bytes))
    # The jars are loaded when the JVM launches and cannot be added to a JVM that a stopped
    # session left running (pytest runs several sessions in one process), so they are always on
    # the classpath, even for `catalog=False`.
    builder = builder.config("spark.jars.packages", f"{ICEBERG_PKG},{POSTGRES_JDBC_PKG}")
    for key, value in RUNTIME_CONFS.items():
        builder = builder.config(key, value)
    if catalog:
        for key, value in catalog_confs(catalog_kind, warehouse).items():
            builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def drop_namespace(spark: SparkSession, namespace: str) -> None:
    """Drop every table (with files) in `lake.<namespace>`, then the namespace. Idempotent."""
    existing = {row[0] for row in spark.sql("SHOW NAMESPACES IN lake").collect()}
    if namespace not in existing:
        return
    for row in spark.sql(f"SHOW TABLES IN lake.{namespace}").collect():
        spark.sql(f"DROP TABLE IF EXISTS lake.{namespace}.{row['tableName']} PURGE")
    spark.sql(f"DROP NAMESPACE IF EXISTS lake.{namespace}")


# --- money, Spark-native -----------------------------------------------------------------------


def to_minor_col(amount: Column, currency: Column) -> Column:
    """`amount` (decimal(38,18)) -> minor units as long, half-even, per the currency's exponent.

    Same result as `money.to_minor`. Out of int64 range or negative gives NULL (a plain cast
    would wrap silently), and ingest refuses any NULL. A string with more than 18 fractional
    digits is rounded half-up by Spark's string->decimal cast before this runs; the data has far
    fewer.
    """
    by_exponent: dict[int, list[str]] = {}
    for code, exp in money.EXPONENTS.items():
        by_exponent.setdefault(exp, []).append(code)
    int64_max = F.lit(Decimal(money.INT64_MAX))
    expr: Column | None = None
    for exp, codes in sorted(by_exponent.items()):
        scaled = F.bround(amount, exp) * F.lit(Decimal(10**exp))
        # a negative amount gives NULL like an out-of-range one: money.to_minor raises on it, and
        # `%` in usd_cents_col truncates toward zero, which would break half-even for negatives
        value = F.when((amount >= 0) & (scaled <= int64_max), scaled.cast("long"))
        expr = (
            F.when(currency.isin(codes), value)
            if expr is None
            else expr.when(currency.isin(codes), value)
        )
    assert expr is not None
    return expr


def usd_cents_col(minor: Column, currency: Column, fx: Mapping[str, Decimal | str]) -> Column:
    """Minor units -> USD cents as long, half-even, exact (integer arithmetic on decimal(38,0)).

    cents = round_half_even(minor * R * 100 / 10^(exp + s)) where rate = R / 10^s, R an integer.
    R*100 and 10^(exp+s) are looked up per currency in literal maps, which keeps the expression
    small (one branch per currency made Spark's code generator give up). A currency without a
    rate, or a result beyond int64, gives NULL.
    """
    numerators: list[Column] = []
    denominators: list[Column] = []
    for code, exp in money.EXPONENTS.items():
        if code not in fx:
            continue
        rate = Decimal(fx[code])
        scale = max(0, -rate.as_tuple().exponent)  # type: ignore[operator]
        numerators += [
            F.lit(code),
            F.lit(Decimal(int(rate.scaleb(scale)) * 100)).cast("decimal(38,0)"),
        ]
        denominators += [F.lit(code), F.lit(Decimal(10 ** (exp + scale))).cast("decimal(38,0)")]
    numerator = minor.cast("decimal(38,0)") * F.create_map(*numerators)[currency]
    denominator = F.create_map(*denominators)[currency]
    remainder = numerator % denominator
    quotient = (numerator - remainder) / denominator  # exact: the difference is divisible
    twice = remainder * F.lit(Decimal(2))
    increment = (
        F.when(twice > denominator, F.lit(1))
        .when(twice == denominator, quotient % F.lit(2))
        .otherwise(F.lit(0))
    )
    cents = quotient + increment
    return F.when(cents <= F.lit(Decimal(money.INT64_MAX)), cents.cast("long"))


# --- owner bank (A/B) --------------------------------------------------------------------------


def owner_bank_id(bank: str) -> str:
    """'A' if the last hex digit of md5(bank) is even, else 'B'. Stable across runs and engines
    (Python's hash() is salted per process, so it must not be used)."""
    digit = int(hashlib.md5(bank.encode()).hexdigest()[-1], 16)  # noqa: S324 - not security
    return "A" if digit % 2 == 0 else "B"


def owner_bank_id_col(bank: Column) -> Column:
    digit = F.conv(F.substring(F.md5(bank), 32, 1), 16, 10).cast("int")
    return F.when(digit % 2 == 0, F.lit("A")).otherwise(F.lit("B"))


# --- exact row index ---------------------------------------------------------------------------

_POSITION_BITS = 33  # monotonically_increasing_id = (partition id << 33) + position in partition


def add_row_index(df: DataFrame, name: str) -> DataFrame:
    """Add `name` = 0-based index of each row in the DataFrame's current row order.

    Equivalent to `rdd.zipWithIndex` but stays on the JVM (a Python round trip over 32M rows is
    far slower). Exactness: per-partition row counts are summed in partition order, and
    `monotonically_increasing_id` supplies the position inside each partition. The input is
    persisted to disk first so both passes see identical partitions. The caller must treat the
    returned frame as persisted.
    """
    df = df.persist(StorageLevel.DISK_ONLY)
    counts = {
        row["pid"]: row["n"]
        for row in df.groupBy(F.spark_partition_id().alias("pid"))
        .agg(F.count("*").alias("n"))
        .collect()
    }
    offsets: dict[int, int] = {}
    running = 0
    for pid in sorted(counts):
        offsets[pid] = running
        running += counts[pid]
    pairs = [x for pid, off in offsets.items() for x in (F.lit(pid), F.lit(off))]
    offset_by_pid = F.create_map(*pairs)
    pid_col = F.spark_partition_id()
    position = F.monotonically_increasing_id() - F.shiftleft(pid_col.cast("long"), _POSITION_BITS)
    return df.withColumn(name, position + offset_by_pid[pid_col].cast("long"))


# --- results files -----------------------------------------------------------------------------


# Files the scripts write themselves. They are excluded from the "dirty" check: a result made by
# this very run, or by the previous one, must not make the code look modified.
OUTPUT_PATHSPECS = (
    ":(exclude)results",
    ":(exclude)docs/eda_*.md",
    ":(exclude)config/thresholds*.yaml",
)


def _git(root: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=root, capture_output=True, text=True, check=True
    ).stdout.strip()


def git_dirty(root: Path = ROOT) -> bool:
    """True if code (anything outside the script outputs) differs from HEAD, untracked included."""
    return bool(_git(root, "status", "--porcelain", "--", ".", *OUTPUT_PATHSPECS))


def provenance() -> dict[str, Any]:
    """git SHA, dirty flag and time. Outside a git checkout (a Glue job runs from a zip) the SHA is
    read from AML_GIT_SHA and `git_dirty` is null: the provenance gate demands `false`, so a run
    that cannot prove its tree is clean is never mistaken for one that can."""
    if (ROOT / ".git").exists():
        sha, dirty = _git(ROOT, "rev-parse", "HEAD"), git_dirty(ROOT)
    else:
        sha, dirty = os.environ.get("AML_GIT_SHA", "unknown"), None
    return {
        "git_sha": sha,
        "git_dirty": dirty,
        "timestamp": datetime.now(UTC).isoformat(timespec="seconds"),
    }


def results_location(value: str) -> Path | str:
    """`--results-dir`: a local directory, or an `s3://bucket/prefix` URI (kept as a string)."""
    return value.rstrip("/") if value.startswith("s3://") else Path(value)


def result_path(base: Path | str, *parts: str) -> Path | str:
    """`base/parts...` for either kind of location (a Path would turn `s3://` into `s3:/`)."""
    if isinstance(base, str):
        return "/".join([base.rstrip("/"), *parts])
    return base.joinpath(*parts)


def _s3_client() -> Any:
    import boto3  # on Glue; locally only needed for an s3:// results location

    return boto3.client("s3")


def write_json(path: Path | str, doc: Mapping[str, Any]) -> None:
    """Write the result JSON to a local path, or upload it when `path` is an s3:// URI (so the
    counts survive a Glue worker that is gone when the run ends)."""
    text = json.dumps(doc, indent=2, sort_keys=True, default=str) + "\n"
    if isinstance(path, str) and path.startswith("s3://"):
        bucket, _, key = path.removeprefix("s3://").partition("/")
        _s3_client().put_object(
            Bucket=bucket, Key=key, Body=text.encode(), ContentType="application/json"
        )
        return
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
