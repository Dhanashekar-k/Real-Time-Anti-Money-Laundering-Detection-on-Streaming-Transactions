"""The 1,000-row spot check of the HI-Large `features_tx` against the oracle (manual M09 A5).

    make cloud-glue-spotcheck DS=hi_large              # [AWS, BILLS] Athena, asks for `yes`
    uv run python -m eval.m09_spot_check --local                # free: HI-Medium on this Mac
    uv run python -m eval.m09_spot_check --local --full-fetch-max-legs 200000   # forces look-back

Why it exists: D80 says the HI-Large feature VALUES were never compared with the oracle (only
counts, uniqueness and NULL/NaN). This recomputes a sample of transactions with
`features/reference.py` + `features/tx_features.py` from the raw legs and compares all 85 features
with the stored `features_tx`, bit for bit (doubles by their IEEE bits, NULL-safe).

The sample (fixed `--seed`): 800 uniform tx_ids; 100 touching one of the sliced accounts; 100 of
those within +-1 h of a slice boundary (D79: `event_ts_ms` multiples of `slice_days`). The last 100
are taken among transactions that touch a sliced account: elsewhere a slice boundary changes
nothing, so the check would be vacuous.

The legs the oracle needs, per account (built here, NOT with the slicing code of
`batch/spark/features.py`, so this is an independent check of that code):
  * an ordinary account: all its legs up to the sampled transaction;
  * a sliced account whose legs up to the transaction number `--full-fetch-max-legs` (1.5M) or
    fewer: all of them (the count is the per-day count through the transaction's day, an upper
    bound);
  * otherwise a LOOK-BACK group: the legs from `window + 1 day` before the transaction (window =
    the largest default window of the spec) up to it, plus the account's first transaction and the
    last IN leg before the look-back (the oracle's only state outside its windows).

Reported in three groups: `ordinary`, `sliced_full`, `sliced_lookback`. The Athena side writes each
query's result to S3 (the workgroup's output location) and this downloads that CSV; nothing is paged
through `get-query-results`. Athena bills per byte scanned: the estimate (an upper bound that
assumes no pruning; Athena has no dry run) is printed before `yes`, and every query is sized to stay
under the workgroup's per-query cap.
"""

import argparse
import json
import math
import random
import re
import struct
import subprocess
import tempfile
import time
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pandas as pd

from batch.spark import common
from features import expand, reference, tx_features
from features.spec import Spec, load_spec

ROOT = Path(__file__).resolve().parents[1]
HOUR = 3_600_000
DAY = 86_400_000
BIG = 2**62
DEFAULT_SLICE_DAYS = 2.0  # D79; the value the features job ran with (results/.../features.json)
FULL_FETCH_MAX_LEGS = 1_500_000
RAW_ROW_COLUMNS = (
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
)
RAW_INT = ("tx_id", "event_ts_ms", "amount_paid_usd_cents", "amount_received_usd_cents")
LEG_FIELDS = ("rid", "account_key", *reference.LEG_COLUMNS)
# the columns of the raw table (csv_to_iceberg): used only to scale the scan estimate
RAW_TABLE_COLUMNS = 16
CAP_SAFETY = 0.8  # a query's scan upper bound must stay under this share of the workgroup cap
_KEY = re.compile(r"^[0-9A-Za-z:_-]+$")


# --- pure helpers (unit-tested) ------------------------------------------------------------------


def sql_key(value: str) -> str:
    """A string literal for an account key; refuses anything that is not a plain key."""
    if not _KEY.match(value):
        raise ValueError(f"not a plain account key: {value!r}")
    return f"'{value}'"


def values_rows(rows: Sequence[Sequence[Any]], alias: str, columns: Sequence[str]) -> str:
    """`(VALUES (..), (..)) AS alias(columns)`: ints bare, strings as checked keys."""
    rendered = [
        "(" + ", ".join(sql_key(v) if isinstance(v, str) else str(int(v)) for v in row) + ")"
        for row in rows
    ]
    return f"(VALUES {', '.join(rendered)}) AS {alias}({', '.join(columns)})"


def look_back_ms(spec: Spec) -> int:
    """The largest default window plus one day (the margin D79 also uses)."""
    return max(spec.window_ms[w] for w in spec.default_windows) + DAY


def near_boundary(ts: int, slice_ms: int) -> bool:
    """Within +-1 h of a multiple of `slice_ms`."""
    r = ts % slice_ms
    return r <= HOUR or r >= slice_ms - HOUR


def draw_ids(rng: random.Random, lo: int, hi: int, n: int) -> list[int]:
    return sorted(rng.sample(range(lo, hi + 1), n))


def pick(rng: random.Random, candidates: Sequence[int], n: int, taken: set[int]) -> list[int]:
    """`n` of the sorted candidates (fewer if there are not that many), none already taken."""
    pool = sorted(set(candidates) - taken)
    return sorted(rng.sample(pool, min(n, len(pool))))


def legs_through_day(per_day: Mapping[int, int], ts: int) -> int:
    """Legs of an account on or before the day of `ts`: an upper bound of the legs up to a tx."""
    day = ts // DAY
    return sum(n for d, n in per_day.items() if d <= day)


@dataclass
class Group:
    """One oracle run: the legs of one account that feed some sampled transactions."""

    account: str
    mode: str  # full | lookback
    tx_ids: set[int] = field(default_factory=set)
    lo_ts: int = 0  # lookback: the first leg timestamp of the window
    hi_ts: int = 0
    rids: list[int] = field(default_factory=list)  # requests whose legs belong to this group
    extra_rids: list[int] = field(default_factory=list)


@dataclass(frozen=True)
class Request:
    rid: int
    account: str
    lo_tx: int
    hi_tx: int
    lo_ts: int
    hi_ts: int


def plan_groups(
    samples: Mapping[int, Mapping[str, Any]],
    sliced: Mapping[str, Mapping[int, int]],
    *,
    look_back: int,
    full_max_legs: int,
) -> list[Group]:
    """Groups for the sampled transactions: one per ordinary account, one per sliced account (the
    'full' ones) and clusters of look-back samples (those within a day of the first)."""
    full: dict[str, Group] = {}
    lookback_samples: dict[str, list[tuple[int, int]]] = defaultdict(list)
    for tx_id, row in samples.items():
        for account in {row["sender_key"], row["receiver_key"]}:
            ts = int(row["event_ts_ms"])
            if account in sliced and legs_through_day(sliced[account], ts) > full_max_legs:
                lookback_samples[account].append((ts, tx_id))
            else:
                g = full.setdefault(account, Group(account, "full"))
                g.tx_ids.add(tx_id)
                g.hi_ts = max(g.hi_ts, ts)
    groups = list(full.values())
    for account, items in lookback_samples.items():
        current: Group | None = None
        first_ts = 0
        for ts, tx_id in sorted(items):
            if current is None or ts - first_ts > DAY:
                current = Group(account, "lookback", lo_ts=ts - look_back)
                first_ts = ts
                groups.append(current)
            current.tx_ids.add(tx_id)
            current.hi_ts = max(current.hi_ts, ts)
    return groups


def window_requests(groups: Sequence[Group]) -> list[Request]:
    """One request per group: a full group reads every leg up to its latest sample, a look-back
    group its window. Assigns the group's `rids`."""
    out = []
    for g in groups:
        rid = len(out)
        lo = g.lo_ts if g.mode == "lookback" else 0
        out.append(Request(rid, g.account, 0, BIG, lo, g.hi_ts))
        g.rids = [rid]
    return out


def build_group_legs(g: Group, legs: pd.DataFrame, extras: pd.DataFrame | None) -> pd.DataFrame:
    """The oracle's input for one group: its window legs plus (look-back only) the extra legs that
    are older than the window. Duplicate (tx_id, direction) are dropped."""
    parts = [legs]
    if g.mode == "lookback" and extras is not None and len(extras):
        parts.append(extras[extras["event_ts_ms"] < g.lo_ts])
    out = pd.concat(parts, ignore_index=True).drop_duplicates(["tx_id", "direction"])
    return out[list(reference.LEG_COLUMNS)].reset_index(drop=True)


def feature_kinds(spec: Spec) -> dict[str, str]:
    """{feature name: 'float' | 'int'} in the committed feature order (85 names)."""
    names = expand.names_path(spec).read_text().split()
    dtypes = reference.output_dtypes(spec)
    tx_names = [n for t in spec.tx_features for n in expand.expand_template(t, spec)]
    kinds: dict[str, str] = {}
    for name in names:
        if name in tx_names:
            kinds[name] = "float" if name == "log10_amount_paid_usd" else "int"
        else:
            base = name[2:]  # s_ / r_
            kinds[name] = "float" if dtypes[base] == "float64" else "int"
    return kinds


def parse_feature(text: str | None, kind: str) -> int | float | None:
    if text is None or text == "":
        return None
    return int(text) if kind == "int" else float(text)


def bits(value: int | float | None) -> tuple:
    """A value as a comparable key: doubles by their IEEE bits (so -0.0 != 0.0, NaN == NaN)."""
    if value is None:
        return ("null",)
    if isinstance(value, float):
        return ("f", struct.pack(">d", value))
    return ("i", int(value))


def _oracle_value(value: Any) -> int | float | None:
    """What the oracle returned, as python: NaN / <NA> are its NULLs."""
    if value is None or value is pd.NA:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, float):
        return value
    return int(value)


def expected_row(
    tx: Mapping[str, Any],
    s_row: Mapping[str, Any],
    r_row: Mapping[str, Any],
    spec: Spec,
    names: Sequence[str],
) -> dict[str, int | float | None]:
    """The 85 features of one transaction from the oracle's S and R rows and the tx features."""
    values: dict[str, Any] = dict(tx_features.compute(tx, spec))
    for prefix, row, role in (("s_", s_row, "S"), ("r_", r_row, "R")):
        for col in reference.role_columns(spec, role):
            values[prefix + col] = row[col]
    missing = [n for n in names if n not in values]
    if missing:
        raise KeyError(f"features the oracle did not give: {missing}")
    return {n: _oracle_value(values[n]) for n in names}


def compare_row(
    tx_id: int,
    expected: Mapping[str, int | float | None],
    stored: Mapping[str, int | float | None] | None,
) -> list[dict[str, Any]]:
    """Mismatching features of one transaction (a missing stored row mismatches in every cell)."""
    if stored is None:
        return [{"tx_id": tx_id, "feature": "*", "oracle": "row present", "stored": "no row"}]
    return [
        {"tx_id": tx_id, "feature": n, "oracle": repr(v), "stored": repr(stored.get(n, "absent"))}
        for n, v in expected.items()
        if bits(v) != bits(stored.get(n, "absent"))  # type: ignore[arg-type]
    ]


def chunk_columns(names: Sequence[str], per_chunk: int) -> list[list[str]]:
    return [list(names[i : i + per_chunk]) for i in range(0, len(names), per_chunk)]


def estimate_scan(
    raw_bytes: float, features_bytes: float, feature_cols: int, per_chunk: int, batches: int
) -> list[tuple[str, float]]:
    """(query, scan upper bound in bytes) assuming no pruning and equal-sized columns."""
    raw_col = raw_bytes / RAW_TABLE_COLUMNS
    feat_col = features_bytes / (feature_cols + 3)
    out = [
        ("bounds (tx_id)", raw_col),
        ("uniform rows (11 columns)", 11 * raw_col),
        ("sliced candidates (11 columns)", 11 * raw_col),
        ("first tx + last IN before look-backs (4 columns, twice)", 8 * raw_col),
    ]
    out += [(f"legs OUT, batch {i + 1} (8 columns)", 8 * raw_col) for i in range(batches)]
    out += [(f"legs IN, batch {i + 1} (8 columns)", 8 * raw_col) for i in range(batches)]
    n_chunks = math.ceil(feature_cols / per_chunk)
    out += [(f"features chunk {i + 1}", (per_chunk + 1) * feat_col) for i in range(n_chunks)]
    return out


def columns_per_chunk(features_bytes: float, feature_cols: int, cap_bytes: float) -> int:
    """How many feature columns one query may read and stay under the safety share of the cap."""
    feat_col = features_bytes / (feature_cols + 3)
    return max(1, min(feature_cols, int(CAP_SAFETY * cap_bytes // feat_col) - 1))


# --- sources: Athena (the cloud) and Spark (local) ------------------------------------------------


class Source:
    """What the check reads: a raw table and a features table. `query` returns a DataFrame whose
    columns in `ints` are int64 and the others strings ('' for NULL)."""

    str_type = "VARCHAR"
    name = "source"
    queries: list[dict[str, Any]]

    def __init__(self) -> None:
        self.queries = []

    def query(self, label: str, sql: str, ints: Sequence[str] = ()) -> pd.DataFrame:
        raise NotImplementedError

    def sliced_per_day(self) -> dict[str, dict[int, int]]:
        raise NotImplementedError

    raw = "raw"
    features = "features"


class SparkSource(Source):
    str_type = "STRING"
    name = "local"

    def __init__(self, raw: str, features: str, hot_legs: int) -> None:
        super().__init__()
        self.raw, self.features, self.hot_legs = raw, features, hot_legs
        self.spark = common.get_spark("m09-spot-check", catalog=True)

    def query(self, label: str, sql: str, ints: Sequence[str] = ()) -> pd.DataFrame:
        start = time.time()
        pdf = self.spark.sql(sql).toPandas()
        for col in pdf.columns:
            if col in ints:
                pdf[col] = pdf[col].astype("int64")
            else:
                pdf[col] = pdf[col].map(lambda v: "" if pd.isna(v) else str(v))
        self.queries.append(
            {"label": label, "rows": len(pdf), "seconds": round(time.time() - start, 1)}
        )
        return pdf

    def sliced_per_day(self) -> dict[str, dict[int, int]]:
        sql = f"""
            WITH legs AS (SELECT sender_key AS k, event_ts_ms FROM {self.raw}
                          UNION ALL SELECT receiver_key, event_ts_ms FROM {self.raw}),
            hot AS (SELECT k FROM legs GROUP BY k HAVING count(*) > {self.hot_legs})
            SELECT l.k AS account, CAST(l.event_ts_ms DIV {DAY} AS BIGINT) AS day, count(*) AS n
            FROM legs l JOIN hot h ON l.k = h.k GROUP BY l.k, l.event_ts_ms DIV {DAY}"""
        pdf = self.query("hot accounts per day", sql, ints=("day", "n"))
        out: dict[str, dict[int, int]] = defaultdict(dict)
        for a, d, n in pdf[["account", "day", "n"]].itertuples(index=False):
            out[a][int(d)] = int(n)
        return dict(out)


class AthenaSource(Source):
    """Athena through the AWS CLI; each query's result CSV is downloaded from S3."""

    name = "athena"

    def __init__(self, ds: str, workgroup: str, sliced_file: Path | None, aws: Any) -> None:
        super().__init__()
        self.raw = f"aml_{ds}.raw_transactions"
        self.features = f"aml_{ds}.features_tx"
        self.ds, self.workgroup, self.sliced_file, self._aws = ds, workgroup, sliced_file, aws
        self.scanned_bytes = 0

    def query(self, label: str, sql: str, ints: Sequence[str] = ()) -> pd.DataFrame:
        qid = self._aws(
            "athena", "start-query-execution", "--work-group", self.workgroup,
            "--query-string", sql,
        )["QueryExecutionId"]  # fmt: skip
        while True:
            time.sleep(2)
            ex = self._aws("athena", "get-query-execution", "--query-execution-id", qid)
            ex = ex["QueryExecution"]
            if ex["Status"]["State"] in {"SUCCEEDED", "FAILED", "CANCELLED"}:
                break
        if ex["Status"]["State"] != "SUCCEEDED":
            raise RuntimeError(f"Athena query {qid} ({label}) {ex['Status']}")
        scanned = int(ex.get("Statistics", {}).get("DataScannedInBytes", 0))
        self.scanned_bytes += scanned
        location = ex["ResultConfiguration"]["OutputLocation"]
        bucket, _, key = location.removeprefix("s3://").partition("/")
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "result.csv"
            self._aws("s3api", "get-object", "--bucket", bucket, "--key", key, str(dest))
            dtypes = {c: "int64" for c in ints}
            header = pd.read_csv(dest, nrows=0).columns
            pdf = pd.read_csv(
                dest,
                dtype={c: dtypes.get(c, "str") for c in header},
                keep_default_na=False,
            )
        self.queries.append(
            {
                "label": label,
                "query_execution_id": qid,
                "data_scanned_bytes": scanned,
                "rows": len(pdf),
            }  # fmt: skip
        )
        return pdf

    def sliced_per_day(self) -> dict[str, dict[int, int]]:
        if self.sliced_file is None or not self.sliced_file.is_file():
            return {}
        doc = json.loads(self.sliced_file.read_text())
        out: dict[str, dict[int, int]] = defaultdict(dict)
        for account, day, n in doc["per_day"]:
            out[account][int(day)] = int(n)
        return dict(out)


# --- the check ---------------------------------------------------------------------------------


def raw_select(src: Source, where: str) -> str:
    cols = ", ".join(RAW_ROW_COLUMNS)
    return f"SELECT {cols} FROM {src.raw} WHERE {where}"


def leg_query(src: Source, direction: str, requests: Sequence[Request]) -> str:
    """The legs of the requested accounts, one direction (so a query reads 8 columns once)."""
    values = values_rows(
        [(r.rid, r.account, r.lo_tx, r.hi_tx, r.lo_ts, r.hi_ts) for r in requests],
        "n",
        ("rid", "acct", "lo_tx", "hi_tx", "lo_ts", "hi_ts"),
    )
    own, other, amount = (
        ("sender_key", "receiver_key", "amount_paid_usd_cents")
        if direction == "OUT"
        else ("receiver_key", "sender_key", "amount_received_usd_cents")
    )
    return f"""
        SELECT n.rid AS rid, n.acct AS account_key, r.tx_id AS tx_id, r.event_ts_ms AS event_ts_ms,
               '{direction}' AS direction, r.{other} AS counterparty_key,
               r.{amount} AS amount_usd_cents, r.payment_currency AS payment_currency,
               r.receiving_currency AS receiving_currency, r.payment_format AS payment_format
        FROM {src.raw} r JOIN {values}
          ON r.{own} = n.acct AND r.tx_id BETWEEN n.lo_tx AND n.hi_tx
         AND r.event_ts_ms BETWEEN n.lo_ts AND n.hi_ts"""


LEG_INTS = ("rid", "tx_id", "event_ts_ms", "amount_usd_cents")


def fetch_legs(src: Source, requests: Sequence[Request], batch: int) -> pd.DataFrame:
    frames = []
    for i in range(0, len(requests), batch):
        part = requests[i : i + batch]
        for d in ("OUT", "IN"):
            frames.append(
                src.query(f"legs {d} {i // batch + 1}", leg_query(src, d, part), ints=LEG_INTS)
            )
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=LEG_FIELDS)


def extras_queries(src: Source, groups: Sequence[Group]) -> tuple[dict[str, int], dict[int, int]]:
    """({account: first tx_id}, {look-back group index: last IN tx_id before the window})."""
    look = [(i, g) for i, g in enumerate(groups) if g.mode == "lookback"]
    if not look:
        return {}, {}
    accounts = sorted({g.account for _, g in look})
    first_values = values_rows([(a,) for a in accounts], "a", ("acct",))
    first = src.query(
        "first tx of look-back accounts",
        f"""SELECT a.acct AS account_key, min(x.tx_id) AS tx_id
            FROM (SELECT sender_key AS k, tx_id FROM {src.raw}
                  UNION ALL SELECT receiver_key, tx_id FROM {src.raw}) x
            JOIN {first_values} ON x.k = a.acct GROUP BY a.acct""",
        ints=("tx_id",),
    )
    last_values = values_rows(
        [(i, g.account, g.lo_ts) for i, g in look], "n", ("gid", "acct", "lo")
    )
    last = src.query(
        "last IN leg before each look-back",
        f"""SELECT n.gid AS gid, max(r.tx_id) AS tx_id
            FROM {src.raw} r JOIN {last_values}
              ON r.receiver_key = n.acct AND r.event_ts_ms < n.lo GROUP BY n.gid""",
        ints=("gid", "tx_id"),
    )
    return (
        {r.account_key: int(r.tx_id) for r in first.itertuples()},
        {int(r.gid): int(r.tx_id) for r in last.itertuples()},
    )


def fetch_features(src: Source, tx_ids: Sequence[int], names: Sequence[str], per_chunk: int):
    """{tx_id: {name: text}} from the features table, in column chunks (each under the cap)."""
    out: dict[int, dict[str, str | None]] = {t: {} for t in tx_ids}
    ids = ", ".join(str(t) for t in tx_ids)
    for i, chunk in enumerate(chunk_columns(names, per_chunk)):
        cols = ", ".join(f"CAST({c} AS {src.str_type}) AS {c}" for c in chunk)
        pdf = src.query(
            f"features chunk {i + 1}",
            f"SELECT tx_id, {cols} FROM {src.features} WHERE tx_id IN ({ids})",
            ints=("tx_id",),
        )
        for row in pdf.to_dict("records"):
            out[int(row["tx_id"])].update({c: row[c] for c in chunk})
    return out


def run_check(src: Source, args: argparse.Namespace, spec: Spec, per_chunk: int) -> dict[str, Any]:
    rng = random.Random(args.seed)
    names = list(feature_kinds(spec))
    kinds = feature_kinds(spec)
    slice_ms = round(args.slice_days * DAY)
    sliced = src.sliced_per_day()

    # 1. the sample
    bounds = src.query(
        "bounds", f"SELECT min(tx_id) AS lo, max(tx_id) AS hi, count(*) AS n FROM {src.raw}",
        ints=("lo", "hi", "n"),
    ).iloc[0]  # fmt: skip
    lo, hi, n = int(bounds["lo"]), int(bounds["hi"]), int(bounds["n"])
    if hi - lo + 1 != n:
        raise RuntimeError(
            f"tx_id is not dense ({lo}..{hi} for {n} rows): the uniform draw needs it"
        )
    uniform_ids = draw_ids(rng, lo, hi, args.n_uniform)
    uniform = src.query(
        "uniform rows",
        raw_select(src, f"tx_id IN ({', '.join(map(str, uniform_ids))})"),
        ints=RAW_INT,
    )
    samples: dict[int, dict[str, Any]] = {}
    cats: dict[int, set[str]] = defaultdict(set)
    for row in uniform.to_dict("records"):
        samples[int(row["tx_id"])] = row
        cats[int(row["tx_id"])].add("uniform")
    if sliced:
        k1, k2 = rng.randrange(1000), rng.randrange(20)
        keys = ", ".join(sql_key(a) for a in sorted(sliced))
        cand = src.query(
            "sliced candidates",
            raw_select(
                src,
                f"(sender_key IN ({keys}) OR receiver_key IN ({keys})) AND (tx_id % 1000 = {k1} "
                f"OR (tx_id % 20 = {k2} AND (event_ts_ms % {slice_ms} <= {HOUR} "
                f"OR event_ts_ms % {slice_ms} >= {slice_ms - HOUR})))",
            ),
            ints=RAW_INT,
        )
        rows = {int(r["tx_id"]): r for r in cand.to_dict("records")}
        touching = [t for t, r in rows.items() if t % 1000 == k1]
        edge = [
            t for t, r in rows.items()
            if t % 20 == k2 and near_boundary(int(r["event_ts_ms"]), slice_ms)
        ]  # fmt: skip
        taken: set[int] = set()
        for label, pool, count in (
            ("sliced", touching, args.n_sliced),
            ("boundary", edge, args.n_boundary),
        ):
            chosen = pick(rng, pool, count, taken)
            taken |= set(chosen)
            for t in chosen:
                samples.setdefault(t, rows[t])
                cats[t].add(label)

    # 2. the legs
    groups = plan_groups(
        samples,
        sliced,
        look_back=look_back_ms(spec) - args.shorten_look_back_days * DAY,
        full_max_legs=args.full_fetch_max_legs,
    )
    requests = window_requests(groups)
    first_tx, last_in = extras_queries(src, groups)
    if args.drop_extras:  # sensitivity test only: the check must then fail
        first_tx, last_in = {}, {}
    extra_of: dict[int, list[Request]] = {}
    for i, g in enumerate(groups):
        if g.mode != "lookback":
            continue
        txs = {t for t in (first_tx.get(g.account), last_in.get(i)) if t is not None}
        extra_of[i] = [
            Request(len(requests) + j, g.account, t, t, 0, BIG) for j, t in enumerate(sorted(txs))
        ]
        for r in extra_of[i]:
            requests.append(r)
        g.extra_rids = [r.rid for r in extra_of[i]]
    legs = fetch_legs(src, requests, args.batch)
    by_rid = {rid: part for rid, part in legs.groupby("rid")}

    # 3. the oracle, per group; the S / R rows of the sampled transactions
    oracle: dict[tuple[str, int], dict[str, Any]] = {}
    mode_of: dict[tuple[str, int], str] = {}
    for g in groups:
        window = by_rid.get(g.rids[0], pd.DataFrame(columns=LEG_FIELDS))
        extras = (
            pd.concat([by_rid[r] for r in g.extra_rids if r in by_rid], ignore_index=True)
            if g.extra_rids and any(r in by_rid for r in g.extra_rids)
            else None
        )
        frame = build_group_legs(g, window, extras)
        out = reference.compute_account_legs(frame, spec)
        out = out[out["tx_id"].isin(g.tx_ids)]
        for row in out.to_dict("records"):
            oracle[(g.account, int(row["tx_id"]), row["role"])] = row  # type: ignore[index]
        for t in g.tx_ids:
            mode_of[(g.account, t)] = g.mode

    # 4. the stored features and the comparison
    stored_text = fetch_features(src, sorted(samples), names, per_chunk)
    mismatches: list[dict[str, Any]] = []

    def fresh() -> dict[str, int]:
        return dict.fromkeys(
            ("transactions", "cells", "mismatching_transactions", "mismatching_cells"), 0
        )

    counts: dict[str, dict[str, int]] = defaultdict(fresh)
    for t in sorted(samples):
        row = samples[t]
        s_key, r_key = row["sender_key"], row["receiver_key"]
        modes = {mode_of[(s_key, t)], mode_of[(r_key, t)]}
        sliced_involved = s_key in sliced or r_key in sliced
        group = (
            "sliced_lookback" if "lookback" in modes
            else "sliced_full" if sliced_involved else "ordinary"
        )  # fmt: skip
        tx = {k: (int(v) if k in RAW_INT else v) for k, v in row.items()}
        expected = expected_row(tx, oracle[(s_key, t, "S")], oracle[(r_key, t, "R")], spec, names)
        text = stored_text.get(t)
        stored = (
            {n: parse_feature(text.get(n), kinds[n]) for n in names}
            if text and len(text) == len(names) else None
        )  # fmt: skip
        bad = compare_row(t, expected, stored)
        for g_name in (group, "all"):
            c = counts[g_name]
            c["transactions"] += 1
            c["cells"] += len(names)
            if bad:
                c["mismatching_transactions"] += 1
                c["mismatching_cells"] += len(bad)
        for b in bad:
            mismatches.append({**b, "group": group, "categories": sorted(cats[t])})
    by_category = {
        c: sum(1 for t in samples if c in cats[t]) for c in ("uniform", "sliced", "boundary")
    }
    return {
        "dataset": args.ds,
        "source": src.name,
        "seed": args.seed,
        "tables": {"raw": src.raw, "features": src.features},
        "tx_id_range": [lo, hi],
        "rows": n,
        "sliced_accounts": sorted(sliced),
        "slice_days": args.slice_days,
        "look_back_ms": look_back_ms(spec) - args.shorten_look_back_days * DAY,
        "sensitivity_test": bool(args.shorten_look_back_days or args.drop_extras),
        "full_fetch_max_legs": args.full_fetch_max_legs,
        "sample_by_category": by_category,
        "sample_size": len(samples),
        "groups": {k: dict(v) for k, v in counts.items()},
        "oracle_groups": {m: sum(1 for g in groups if g.mode == m) for m in ("full", "lookback")},
        "features_compared_per_transaction": len(names),
        "mismatches_total": len(mismatches),
        "first_mismatch": mismatches[0] if mismatches else None,
        "mismatches_listed": mismatches[:50],
    }


# --- the command line --------------------------------------------------------------------------


def _s3_bytes(aws_profile: str, region: str, location: str) -> int:
    out = subprocess.run(
        ["aws", "--profile", aws_profile, "--region", region, "s3", "ls", "--recursive",
         "--summarize", location.rstrip("/") + "/data/"],
        capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    m = re.search(r"Total Size:\s*(\d+)", out)
    if not m:
        raise RuntimeError(f"no Total Size in the listing of {location}")
    return int(m.group(1))


def _table_bytes(aws: Any, aws_profile: str, region: str, ds: str, table: str) -> int:
    got = aws("glue", "get-table", "--database-name", f"aml_{ds}", "--name", table)
    return _s3_bytes(aws_profile, region, got["Table"]["StorageDescriptor"]["Location"])


def _fmt_gb(n: float) -> str:
    return f"{n / 2**30:.2f} GiB"


def run_athena(args: argparse.Namespace, spec: Spec) -> dict[str, Any]:
    from ops import cloud_glue

    out = cloud_glue._terraform_outputs()
    wg = out["workgroup"]
    aws = cloud_glue._aws
    cfg = aws("athena", "get-work-group", "--work-group", wg)["WorkGroup"]["Configuration"]
    cap = int(cfg.get("BytesScannedCutoffPerQuery") or 0)
    if not cap:
        raise SystemExit(f"workgroup {wg} has no per-query scan cap: refusing to run without one")
    raw_b = args.raw_bytes or _table_bytes(
        aws, cloud_glue.PROFILE, cloud_glue.REGION, args.ds, "raw_transactions"
    )
    feat_b = args.features_bytes or _table_bytes(
        aws, cloud_glue.PROFILE, cloud_glue.REGION, args.ds, "features_tx"
    )
    n_feat = len(feature_kinds(spec))
    per_chunk = columns_per_chunk(feat_b, n_feat, cap)
    plan = estimate_scan(raw_b, feat_b, n_feat, per_chunk, batches=2)
    biggest = max(b for _, b in plan)
    total = sum(b for _, b in plan)
    if biggest > CAP_SAFETY * cap and per_chunk == 1:
        raise SystemExit("a single query could exceed the per-query cap: not running")
    n_tx = args.n_uniform + args.n_sliced + args.n_boundary
    banner = [
        f"spot check of {args.ds}: {n_tx} transactions, seed {args.seed}",
        f"Athena queries in workgroup {wg}: up to {len(plan)}; results go to S3 and are downloaded",
        f"tables: raw {_fmt_gb(raw_b)}, features {_fmt_gb(feat_b)}; per-query cap {_fmt_gb(cap)}",
        f"scan estimate, an UPPER BOUND with no pruning (Athena has no dry run): "
        f"{_fmt_gb(total)} in all; largest query {_fmt_gb(biggest)} "
        f"({'under' if biggest <= cap else 'OVER'} the cap)",
        "Athena bills per TB scanned; the measured bytes are written to the result file",
    ]
    if biggest > cap:
        raise SystemExit("\n".join(banner) + "\nNOT RUNNING: an estimated query is over the cap")
    cloud_glue.confirm(banner)
    sliced_file = (
        Path(args.sliced_file)
        if args.sliced_file
        else (ROOT / "results" / "M09" / args.ds / "slice_groups_per_day.json")
    )
    src = AthenaSource(args.ds, wg, sliced_file, aws)
    doc = run_check(src, args, spec, per_chunk)
    doc["athena"] = {
        "workgroup": wg,
        "per_query_cap_bytes": cap,
        "table_bytes": {"raw_transactions": raw_b, "features_tx": feat_b},
        "estimate_upper_bound_bytes": int(total),
        "scanned_bytes_total": src.scanned_bytes,
        "queries": src.queries,
    }
    return doc


def run_local(args: argparse.Namespace, spec: Spec) -> dict[str, Any]:
    src = SparkSource(args.local_raw, args.local_features, args.hot_legs)
    doc = run_check(src, args, spec, per_chunk=len(feature_kinds(spec)))
    doc["queries"] = src.queries
    return doc


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_large", choices=("hi_small", "hi_large"))
    p.add_argument(
        "--local", action="store_true", help="read the local Iceberg tables instead of Athena"
    )
    p.add_argument("--local-raw", default="lake.aml_hi_medium.raw_transactions")
    p.add_argument("--local-features", default="lake.aml_hi_medium_sliced.features_tx")
    p.add_argument("--hot-legs", type=int, default=500_000)
    p.add_argument("--seed", type=int, default=20261203)
    p.add_argument("--n-uniform", type=int, default=800)
    p.add_argument("--n-sliced", type=int, default=100)
    p.add_argument("--n-boundary", type=int, default=100)
    p.add_argument("--slice-days", type=float, default=DEFAULT_SLICE_DAYS)
    p.add_argument("--full-fetch-max-legs", type=int, default=FULL_FETCH_MAX_LEGS)
    p.add_argument(
        "--shorten-look-back-days",
        type=int,
        default=0,
        help="SENSITIVITY TEST ONLY: shorten the look-back; the check must then fail",
    )
    p.add_argument(
        "--drop-extras",
        action="store_true",
        help="SENSITIVITY TEST ONLY: omit the first tx and the last IN leg; must fail",
    )
    p.add_argument("--batch", type=int, default=2000, help="requests per legs query")
    p.add_argument("--sliced-file", help="per-day legs of the sliced accounts (Athena mode)")
    p.add_argument("--raw-bytes", type=int, default=0)
    p.add_argument("--features-bytes", type=int, default=0)
    p.add_argument("--out", type=Path)
    args = p.parse_args(argv)
    spec = load_spec()
    doc = run_local(args, spec) if args.local else run_athena(args, spec)
    doc = {**common.provenance(), **doc}
    out = args.out or (
        ROOT / "results" / "M09" / ("hi_medium" if args.local else args.ds)
        / ("spot_check_local.json" if args.local else "spot_check.json")
    )  # fmt: skip
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, indent=2, default=str) + "\n")
    summary = {"sample": doc["sample_size"], "groups": doc["groups"],
               "mismatches": doc["mismatches_total"], "first": doc["first_mismatch"]}  # fmt: skip
    print(json.dumps(summary, indent=2, default=str))
    if doc["mismatches_total"]:
        raise SystemExit(
            f"{doc['mismatches_total']} mismatching cells: first = {doc['first_mismatch']}"
        )


if __name__ == "__main__":
    main()
