"""Deterministic, aliased evidence of one case (M06 §1, D07, D26).

    alerts of the case -> as_of = the latest alert -> 2-hop neighbourhood of the subject inside
    (as_of_ts - 72 h, as_of_ts] and tx_id <= as_of_tx_id -> cap at MAX_EDGES (D64) -> alias -> store

What keeps labels out: the lake is read through a WHITELIST of columns (`EVIDENCE_COLUMNS`); a
table that arrives with any other column is refused (`LeakageError`), and the query names its
columns explicitly. Nothing here knows which columns hold ground truth.

Hops: hop 0 = the subject and the counterparty of each alert; hop 1 = the other endpoints of the
edges that touch hop 0; hop 2 = the other endpoints of the edges that touch hop 1. The evidence
holds the edges of the first two expansions.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from typing import Any, NamedTuple, Protocol

import duckdb
import pyarrow as pa

from services.agent.aliasing import AliasMap, build_alias_map
from services.agent.models import Edge, Evidence, Node

EVIDENCE_COLUMNS: tuple[str, ...] = (
    "tx_id",
    "event_ts_ms",
    "sender_key",
    "receiver_key",
    "amount_paid_usd_cents",
    "payment_currency",
    "receiving_currency",
    "payment_format",
)
WINDOW_MS = 72 * 3_600_000  # (as_of_ts - 72 h, as_of_ts]: the longest feature window (D04)
MAX_EDGES = 150  # D64: the ceiling; the p90 of total_edges is 5,676 (hub cases truncate at any cap)
DAY_MS = 86_400_000
# The small profile of a node, taken from the alert's stored feature vector (as the model saw it).
# The subject reads the `s_` (sender) values of the alert, a counterparty the `r_` (receiver) ones.
PROFILE_FEATURES: tuple[str, ...] = (
    "out_count_24h",
    "out_count_72h",
    "in_count_72h",
    "out_sum_usd_cents_72h",
    "in_sum_usd_cents_72h",
    "distinct_out_cp_72h",
    "distinct_in_cp_72h",
    "pass_through_ratio_72h",
    "account_age_minutes",
)

NEIGHBORS_SQL = f"""
SELECT {", ".join(EVIDENCE_COLUMNS)}
FROM tx
WHERE event_ts_ms > ? AND event_ts_ms <= ? AND tx_id <= ?
  AND (sender_key IN (SELECT unnest(?::VARCHAR[])) OR receiver_key IN (SELECT unnest(?::VARCHAR[])))
ORDER BY event_ts_ms, tx_id
"""


class EvidenceError(RuntimeError):
    """The evidence cannot be built (a missing case, an alerted transaction not in the lake)."""


class LeakageError(RuntimeError):
    """The lake loader returned a column outside the evidence whitelist."""


class RawTx(NamedTuple):
    tx_id: int
    event_ts_ms: int
    sender_key: str
    receiver_key: str
    amount_paid_usd_cents: int
    payment_currency: str
    receiving_currency: str
    payment_format: str


@dataclass(frozen=True)
class AlertInput:
    tx_id: int
    sender_key: str
    receiver_key: str
    event_ts_ms: int
    feature_values: dict[str, Any] | None  # the vector as scored; None or {} gives no profile


@dataclass(frozen=True)
class CaseInput:
    case_id: int
    bank_id: str
    subject_key: str
    alerts: list[AlertInput]


class TxSource(Protocol):
    def neighbors(
        self, accounts: Collection[str], *, after_ts_ms: int, upto_ts_ms: int, max_tx_id: int
    ) -> list[RawTx]:
        """Transactions with `after_ts_ms < event_ts_ms <= upto_ts_ms` and `tx_id <= max_tx_id`
        whose sender or receiver is in `accounts`, in (event_ts_ms, tx_id) order."""
        ...


class ArrowTxSource:
    """Serves `neighbors` from one Arrow table per UTC day, queried with in-process DuckDB.

    `load_day(day_start_ms)` returns the evidence columns of the rows of that UTC day. Days are
    cached (a case needs at most four, and neighbouring cases share them).
    """

    def __init__(self, load_day: Callable[[int], pa.Table], cache_days: int = 6) -> None:
        self._load_day = load_day
        self._cache_days = cache_days
        self._cache: dict[int, pa.Table] = {}

    def _day(self, day_start_ms: int) -> pa.Table:
        if day_start_ms not in self._cache:
            table = self._load_day(day_start_ms)
            extra = [c for c in table.column_names if c not in EVIDENCE_COLUMNS]
            if extra:
                raise LeakageError(f"columns outside the evidence whitelist: {extra}")
            missing = [c for c in EVIDENCE_COLUMNS if c not in table.column_names]
            if missing:
                raise EvidenceError(f"the loader did not return the columns {missing}")
            self._cache[day_start_ms] = table
            while len(self._cache) > self._cache_days:
                self._cache.pop(next(iter(self._cache)))
        return self._cache[day_start_ms]

    def neighbors(
        self, accounts: Collection[str], *, after_ts_ms: int, upto_ts_ms: int, max_tx_id: int
    ) -> list[RawTx]:
        if not accounts:
            return []
        first = (after_ts_ms + 1) - (after_ts_ms + 1) % DAY_MS
        tables = [self._day(d) for d in range(first, upto_ts_ms + 1, DAY_MS)]
        keys = sorted(accounts)
        con = duckdb.connect()
        try:
            con.register("tx", pa.concat_tables(tables))
            rows = con.execute(
                NEIGHBORS_SQL, [after_ts_ms, upto_ts_ms, max_tx_id, keys, keys]
            ).fetchall()
        finally:
            con.close()
        return [RawTx(*row) for row in rows]


class IcebergDayLoader:
    """`load_day` over the lake's `raw_transactions` PyIceberg table: the whitelisted columns and a
    millisecond range, nothing else."""

    def __init__(self, table: Any) -> None:
        self._table = table

    def __call__(self, day_start_ms: int) -> pa.Table:
        row_filter = f"event_ts_ms >= {day_start_ms} AND event_ts_ms < {day_start_ms + DAY_MS}"
        scan = self._table.scan(row_filter=row_filter, selected_fields=EVIDENCE_COLUMNS)
        return scan.to_arrow().select(list(EVIDENCE_COLUMNS))


def glue_catalog_properties(env: Mapping[str, str]) -> dict[str, str]:
    """PyIceberg properties of the Glue catalog (EKS, `AML_CATALOG=glue`): the region from
    `AWS_REGION`, credentials from the default chain (EKS Pod Identity in a Pod), files through
    fsspec/s3fs so botocore refreshes them. The same setting as `stream/replayer/catalog.py` (kept
    in step by hand: a service does not import the replayer)."""
    region = env.get("AWS_REGION") or env.get("AWS_DEFAULT_REGION") or "us-east-2"
    return {
        "type": "glue",
        "glue.region": region,
        "s3.region": region,
        "py-io-impl": "pyiceberg.io.fsspec.FsspecFileIO",
    }


def open_lake_table(ds: str) -> Any:
    """The `aml_<ds>.raw_transactions` table. By default through the JDBC catalog the Spark jobs
    wrote (D10); with `AML_CATALOG=glue` (the EKS worker, M14) through the Glue catalog.

    The jdbc setting has the same location and catalog database as `batch/spark/common.py` (kept in
    step by hand: a service does not import the Spark package). The catalog database is the lake's,
    not the `aml` case store.
    """
    if os.environ.get("AML_CATALOG") == "glue":
        from pyiceberg.catalog import load_catalog

        return load_catalog("lake", **glue_catalog_properties(os.environ)).load_table(
            f"aml_{ds}.raw_transactions"
        )
    from pyiceberg.catalog.sql import SqlCatalog

    root = os.environ.get("AML_DATA_ROOT") or "/Volumes/Shekar_ssd/project_2"
    password = os.environ.get("AML_PG_PASSWORD", "postgres")
    # a Pod has neither this machine's localhost nor its SSD: the kind rehearsal's worker is given
    # the catalog database and the warehouse path (the replayer's AML_ICEBERG_URI, M14)
    uri = os.environ.get("AML_ICEBERG_URI") or (
        f"postgresql+psycopg2://postgres:{password}@localhost:5432/iceberg_catalog"
    )
    warehouse = os.environ.get("AML_WAREHOUSE") or f"file://{root}/warehouse"
    catalog = SqlCatalog("lake", uri=uri, warehouse=warehouse)
    return catalog.load_table(f"aml_{ds}.raw_transactions")


def _endpoints(txs: Collection[RawTx]) -> set[str]:
    return {t.sender_key for t in txs} | {t.receiver_key for t in txs}


def _profile(feature_values: dict[str, Any] | None, prefix: str) -> dict[str, Any] | None:
    if not feature_values:
        return None
    return {name: feature_values.get(prefix + name) for name in PROFILE_FEATURES}


def build_evidence(case: CaseInput, source: TxSource) -> tuple[Evidence, AliasMap]:
    """The aliased evidence of `case` and the alias map that undoes it."""
    if not case.alerts:
        raise EvidenceError(f"case {case.case_id} has no alerts")
    latest = max(case.alerts, key=lambda a: a.tx_id)
    as_of_tx_id, as_of_ts_ms = latest.tx_id, latest.event_ts_ms
    after = as_of_ts_ms - WINDOW_MS

    def fetch(accounts: Collection[str]) -> list[RawTx]:
        return source.neighbors(
            accounts, after_ts_ms=after, upto_ts_ms=as_of_ts_ms, max_tx_id=as_of_tx_id
        )

    seeds = {case.subject_key} | {a.receiver_key for a in case.alerts}
    hop = dict.fromkeys(seeds, 0)
    first_ring = fetch(seeds)
    ring1 = _endpoints(first_ring) - seeds
    hop |= dict.fromkeys(ring1, 1)
    second_ring = fetch(ring1) if ring1 else []
    hop |= dict.fromkeys(_endpoints(second_ring) - set(hop), 2)

    found = {t.tx_id: t for t in (*first_ring, *second_ring)}
    for t in found.values():  # belt and braces: the source must honour the cutoff
        if t.tx_id > as_of_tx_id or not after < t.event_ts_ms <= as_of_ts_ms:
            raise EvidenceError(f"the source returned tx {t.tx_id} outside the cutoff")
    alerted = {a.tx_id for a in case.alerts}
    if missing := sorted(alerted - set(found)):
        raise EvidenceError(f"alerted tx {missing} not found in the lake inside the window")

    # cap: alerted first, then edges touching the subject, then the largest amounts
    ranked = sorted(
        found.values(),
        key=lambda t: (
            t.tx_id not in alerted,
            case.subject_key not in (t.sender_key, t.receiver_key),
            -t.amount_paid_usd_cents,
            t.tx_id,
        ),
    )
    kept = sorted(ranked[:MAX_EDGES], key=lambda t: (t.event_ts_ms, t.tx_id))

    order = [case.subject_key]
    for t in kept:
        order += [t.sender_key, t.receiver_key]
    amap = build_alias_map(order)

    profiles: dict[str, dict[str, Any] | None] = {}
    for a in sorted(case.alerts, key=lambda a: a.tx_id):
        profiles[a.receiver_key] = _profile(a.feature_values, "r_")
    profiles[case.subject_key] = _profile(latest.feature_values, "s_")

    nodes = [
        Node(account=alias, bank=amap.bank_of(key), hop=hop[key], profile=profiles.get(key))
        for key, alias in amap.accounts.items()
    ]
    edges = [
        Edge(
            tx_id=t.tx_id,
            event_ts_ms=t.event_ts_ms,
            sender=amap.account(t.sender_key),
            receiver=amap.account(t.receiver_key),
            amount_usd_cents=t.amount_paid_usd_cents,
            payment_currency=t.payment_currency,
            receiving_currency=t.receiving_currency,
            payment_format=t.payment_format,
            alerted=t.tx_id in alerted,
        )
        for t in kept
    ]
    evidence = Evidence(
        as_of_tx_id=as_of_tx_id,
        as_of_ts_ms=as_of_ts_ms,
        nodes=nodes,
        edges=edges,
        truncated=len(found) > MAX_EDGES,
        total_edges=len(found),
    )
    return evidence, amap


# ---- the stored document and the case store ----------------------------------------------------


def evidence_to_doc(evidence: Evidence, alias_map: AliasMap) -> dict[str, Any]:
    """The JSON of `case_evidence.evidence`: the aliased evidence and, beside it, the alias map."""
    doc = evidence.model_dump(mode="json", exclude={"as_of_tx_id", "as_of_ts_ms"})
    doc["alias_map"] = alias_map.to_json()
    return doc


def evidence_from_doc(
    as_of_tx_id: int, as_of_ts_ms: int, doc: dict[str, Any]
) -> tuple[Evidence, AliasMap]:
    rest = {k: v for k, v in doc.items() if k != "alias_map"}
    evidence = Evidence.model_validate(
        {"as_of_tx_id": as_of_tx_id, "as_of_ts_ms": as_of_ts_ms, **rest}
    )
    for node in evidence.nodes:  # JSONB loses key order, and the prompt writes a profile in order
        if node.profile:
            node.profile = {k: node.profile[k] for k in PROFILE_FEATURES if k in node.profile}
    return evidence, AliasMap.from_json(doc["alias_map"])


def load_case_input(conn: Any, case_id: int) -> CaseInput:
    row = conn.execute(
        "SELECT bank_id, subject_key FROM cases WHERE case_id = %s", (case_id,)
    ).fetchone()
    if row is None:
        raise EvidenceError(f"case {case_id} does not exist")
    alerts = conn.execute(
        "SELECT tx_id, sender_key, receiver_key, event_ts_ms, feature_values "
        "FROM alerts WHERE case_id = %s ORDER BY tx_id",
        (case_id,),
    ).fetchall()
    return CaseInput(
        case_id=case_id,
        bank_id=row[0],
        subject_key=row[1],
        alerts=[AlertInput(*a) for a in alerts],
    )


def store_evidence(conn: Any, case_id: int, evidence: Evidence, alias_map: AliasMap) -> None:
    from psycopg.types.json import Jsonb

    conn.execute(
        "INSERT INTO case_evidence (case_id, as_of_tx_id, as_of_ts_ms, evidence) "
        "VALUES (%s, %s, %s, %s) "
        "ON CONFLICT (case_id) DO UPDATE SET as_of_tx_id = EXCLUDED.as_of_tx_id, "
        "as_of_ts_ms = EXCLUDED.as_of_ts_ms, evidence = EXCLUDED.evidence, built_at = now()",
        (
            case_id,
            evidence.as_of_tx_id,
            evidence.as_of_ts_ms,
            Jsonb(evidence_to_doc(evidence, alias_map)),
        ),
    )


def load_evidence(conn: Any, case_id: int) -> tuple[Evidence, AliasMap]:
    row = conn.execute(
        "SELECT as_of_tx_id, as_of_ts_ms, evidence FROM case_evidence WHERE case_id = %s",
        (case_id,),
    ).fetchone()
    if row is None:
        raise EvidenceError(f"no evidence stored for case {case_id}")
    return evidence_from_doc(row[0], row[1], row[2])


def build_case_evidence(conn: Any, case_id: int, source: TxSource) -> Evidence:
    """Read the case, build its evidence, store it (rebuilding in place); return the evidence."""
    evidence, alias_map = build_evidence(load_case_input(conn, case_id), source)
    store_evidence(conn, case_id, evidence, alias_map)
    return evidence
