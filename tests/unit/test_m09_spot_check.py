"""The spot-check's own logic (eval/m09_spot_check.py): sample planning, the look-back group
construction against the oracle on synthetic legs, the NULL-safe bit comparison, SQL rendering and
the scan estimate. No Spark, no AWS."""

import random

import pandas as pd
import pytest

from eval import m09_spot_check as sc
from features import reference
from features.spec import load_spec

pytestmark = pytest.mark.unit

SPEC = load_spec()


def test_look_back_is_the_largest_default_window_plus_a_day() -> None:
    assert sc.look_back_ms(SPEC) == 72 * sc.HOUR + sc.DAY


def test_sql_literals_refuse_anything_but_plain_keys() -> None:
    assert sc.sql_key("070:100428738") == "'070:100428738'"
    for bad in ("a'b", "a b", "x;--", ""):
        with pytest.raises(ValueError):
            sc.sql_key(bad)
    assert sc.values_rows([(1, "a:b", 5)], "n", ("rid", "acct", "t")) == (
        "(VALUES (1, 'a:b', 5)) AS n(rid, acct, t)"
    )


def test_boundary_window_is_one_hour_each_side() -> None:
    s = 2 * sc.DAY
    assert sc.near_boundary(5 * s, s) and sc.near_boundary(5 * s + sc.HOUR, s)
    assert sc.near_boundary(5 * s - sc.HOUR, s) and not sc.near_boundary(5 * s + sc.HOUR + 1, s)
    assert not sc.near_boundary(5 * s - sc.HOUR - 1, s)


def test_the_draw_is_seeded_and_picks_are_disjoint() -> None:
    a = sc.draw_ids(random.Random(1), 1, 1000, 50)
    assert a == sc.draw_ids(random.Random(1), 1, 1000, 50) and len(set(a)) == 50
    rng = random.Random(2)
    first = sc.pick(rng, list(range(100)), 10, set())
    second = sc.pick(rng, list(range(100)), 10, set(first))
    assert not set(first) & set(second)
    assert len(sc.pick(rng, [1, 2], 10, set())) == 2  # fewer when there are not enough


def _row(tx: int, ts: int, s: str, r: str) -> dict:
    return {"tx_id": tx, "event_ts_ms": ts, "sender_key": s, "receiver_key": r}


def test_plan_groups_splits_by_mode_and_clusters_look_backs() -> None:
    per_day = {19_000 + i: 400_000 for i in range(10)}  # 4M legs over 10 days
    ts0 = 19_005 * sc.DAY + 1000
    samples = {
        1: _row(1, 19_000 * sc.DAY + 5, "H:1", "A:1"),  # H's first day: 400k legs, so a full fetch
        2: _row(2, ts0, "H:1", "A:2"),
        3: _row(3, ts0 + sc.HOUR, "B:1", "H:1"),  # same day as 2: one cluster
        4: _row(4, ts0 + 3 * sc.DAY, "H:1", "A:3"),  # another cluster
    }
    groups = sc.plan_groups(
        samples, {"H:1": per_day}, look_back=sc.look_back_ms(SPEC), full_max_legs=1_500_000
    )
    look = [g for g in groups if g.mode == "lookback"]
    assert len(look) == 2 and sorted(len(g.tx_ids) for g in look) == [1, 2]
    full = {g.account: g for g in groups if g.mode == "full"}
    assert full["H:1"].tx_ids == {1}  # the early sample is within the full-fetch size
    assert {"A:1", "A:2", "A:3", "B:1"} <= set(full)  # ordinary accounts are always full
    requests = sc.window_requests(groups)
    assert [r.rid for r in requests] == list(range(len(groups)))
    lb = next(r for r in requests if r.account == "H:1" and r.lo_ts > 0)
    assert lb.hi_ts - lb.lo_ts >= sc.look_back_ms(SPEC)


def test_compare_is_null_safe_and_bitwise() -> None:
    expected = {"a": 1, "b": 0.0, "c": None, "d": 2.5}
    assert sc.compare_row(1, expected, dict(expected)) == []
    bad = sc.compare_row(1, expected, {"a": 1, "b": -0.0, "c": 0, "d": 2.5})
    assert [m["feature"] for m in bad] == ["b", "c"]  # -0.0 != 0.0; NULL != 0
    assert sc.compare_row(1, expected, None)[0]["stored"] == "no row"
    assert sc.bits(float("nan")) == sc.bits(float("nan"))
    assert sc._oracle_value(float("nan")) is None and sc._oracle_value(pd.NA) is None
    assert sc.parse_feature("", "int") is None and sc.parse_feature("1.0E-4", "float") == 1e-4
    assert sc.parse_feature("42", "int") == 42


def test_feature_kinds_cover_the_85_names() -> None:
    kinds = sc.feature_kinds(SPEC)
    assert len(kinds) == 85 and kinds["log10_amount_paid_usd"] == "float"
    assert kinds["s_pass_through_ratio_1h"] == "float" and kinds["is_cross_currency"] == "int"


def test_chunks_and_the_estimate_stay_under_the_cap() -> None:
    cap = 10 * 2**30
    per = sc.columns_per_chunk(60 * 2**30, 85, cap)
    assert 1 <= per < 85
    plan = sc.estimate_scan(8 * 2**30, 60 * 2**30, 85, per, batches=2)
    assert max(b for _, b in plan) <= cap
    assert sc.columns_per_chunk(1 * 2**30, 85, cap) == 85  # a small table needs one chunk
    assert sum(len(c) for c in sc.chunk_columns(list("abcdefg"), 3)) == 7


def _legs(rng: random.Random, n: int) -> pd.DataFrame:
    """One account's legs: bursts, gaps of 8 to 12 days with no IN leg, ties, self transfers."""
    ts, rows = 1_662_033_600_000, []
    quiet = 0
    for tx in range(1, n + 1):
        mode = rng.random()
        if mode < 0.08:
            ts += rng.choice([8, 9, 12]) * sc.DAY
            quiet = rng.randint(3, 15)
        elif mode < 0.2:
            pass
        else:
            ts += rng.randrange(0, 5 * sc.HOUR)
        direction = "OUT" if quiet > 0 or rng.random() < 0.5 else "IN"
        quiet = max(0, quiet - 1)
        pay = rng.choice(["US Dollar", "Euro", "Yen"])
        for d in (direction,) if rng.random() > 0.05 else ("OUT", "IN"):
            rows.append(
                (tx, ts, d, f"C:{rng.randrange(5)}", rng.randrange(0, 10**6), pay,
                 rng.choice(["US Dollar", "Euro", "Yen"]), rng.choice(["ACH", "WIRE", "CASH"]))
            )  # fmt: skip
    return pd.DataFrame(rows, columns=list(reference.LEG_COLUMNS)).astype(
        {"tx_id": "int64", "event_ts_ms": "int64", "amount_usd_cents": "int64"}
    )


def _values(frame: pd.DataFrame) -> dict:
    return {
        (int(r["tx_id"]), r["role"]): {
            k: sc._oracle_value(v) for k, v in r.items() if k not in ("role", "tx_id")
        }
        for r in frame.to_dict("records")
    }


@pytest.mark.parametrize("seed", range(12))
def test_a_look_back_group_gives_the_one_group_answer(seed: int) -> None:
    """The construction used for big accounts (window + first tx + last IN before it) must give
    the oracle's full-history answer for the sampled transaction."""
    full_legs = _legs(random.Random(seed), 150)
    full = _values(reference.compute_account_legs(full_legs, SPEC))
    rng = random.Random(1000 + seed)
    look = sc.look_back_ms(SPEC)
    for tx in rng.sample(sorted(set(full_legs["tx_id"])), 12):
        ts = int(full_legs.loc[full_legs["tx_id"] == tx, "event_ts_ms"].iloc[0])
        lo = ts - look
        window = full_legs[(full_legs["event_ts_ms"] >= lo) & (full_legs["event_ts_ms"] <= ts)]
        first = full_legs[full_legs["tx_id"] == full_legs["tx_id"].min()]
        before_in = full_legs[(full_legs["direction"] == "IN") & (full_legs["event_ts_ms"] < lo)]
        extras = [first]
        if len(before_in):
            extras.append(full_legs[full_legs["tx_id"] == before_in["tx_id"].max()])
        group = sc.Group("A:1", "lookback", {tx}, lo_ts=lo, hi_ts=ts)
        legs = sc.build_group_legs(group, window, pd.concat(extras, ignore_index=True))
        got = _values(reference.compute_account_legs(legs, SPEC))
        for role in ("S", "R"):
            if (tx, role) in full:
                assert got[(tx, role)] == full[(tx, role)], (seed, tx, role)


def test_without_the_extras_the_construction_is_caught() -> None:
    """Sensitivity: a window alone is not enough (account age and hold time need the extras)."""
    caught = 0
    for seed in range(12):
        legs = _legs(random.Random(seed), 150)
        full = _values(reference.compute_account_legs(legs, SPEC))
        for tx in sorted(set(legs["tx_id"]))[40::10]:
            ts = int(legs.loc[legs["tx_id"] == tx, "event_ts_ms"].iloc[0])
            window = legs[
                (legs["event_ts_ms"] >= ts - sc.look_back_ms(SPEC)) & (legs["event_ts_ms"] <= ts)
            ]
            got = _values(reference.compute_account_legs(window.reset_index(drop=True), SPEC))
            caught += any(
                got.get((tx, r)) != full.get((tx, r)) for r in ("S", "R") if (tx, r) in full
            )
    assert caught > 0


class FakeAws:
    """`_aws` for AthenaSource: start-query, get-query-execution, and get-object writing the CSV."""

    def __init__(self, csv_text: str, scanned: int = 123) -> None:
        self.csv_text, self.scanned, self.calls = csv_text, scanned, []

    def __call__(self, *args: str, quiet: bool = False):
        self.calls.append(args)
        if args[:2] == ("athena", "start-query-execution"):
            return {"QueryExecutionId": "q-1"}
        if args[:2] == ("athena", "get-query-execution"):
            return {
                "QueryExecution": {
                    "Status": {"State": "SUCCEEDED"},
                    "Statistics": {"DataScannedInBytes": self.scanned},
                    "ResultConfiguration": {"OutputLocation": "s3://bkt/athena-results/q-1.csv"},
                }
            }
        assert args[:2] == ("s3api", "get-object")
        args_list = list(args)
        assert args_list[args_list.index("--key") + 1] == "athena-results/q-1.csv"
        open(args_list[-1], "w").write(self.csv_text)
        return {}


def test_athena_source_downloads_the_result_csv_and_types_it(monkeypatch) -> None:
    monkeypatch.setattr(sc.time, "sleep", lambda s: None)
    aws = FakeAws('"tx_id","s_x","r_x"\n"7","1.0E-4",""\n"8","","3"\n')
    src = sc.AthenaSource("hi_large", "wg", None, aws)
    pdf = src.query("t", "SELECT 1", ints=("tx_id",))
    assert pdf["tx_id"].tolist() == [7, 8] and pdf["s_x"].tolist() == ["1.0E-4", ""]
    assert pdf["r_x"].tolist() == ["", "3"]  # NULL arrives as an empty string
    assert src.scanned_bytes == 123 and src.queries[0]["query_execution_id"] == "q-1"
    assert not any("get-query-results" in c for call in aws.calls for c in call)  # never paged
    assert src.raw == "aml_hi_large.raw_transactions"


def test_leg_and_extras_queries_render_for_both_directions() -> None:
    src = sc.AthenaSource("hi_large", "wg", None, None)
    req = [sc.Request(0, "070:1", 0, sc.BIG, 5, 9)]
    out_sql, in_sql = (sc.leg_query(src, d, req) for d in ("OUT", "IN"))
    assert "r.sender_key = n.acct" in out_sql and "amount_paid_usd_cents" in out_sql
    assert "r.receiver_key = n.acct" in in_sql and "amount_received_usd_cents" in in_sql
    assert "(VALUES (0, '070:1', 0, 4611686018427387904, 5, 9))" in out_sql
    assert "label" not in out_sql.lower() and "is_laundering" not in out_sql  # no label column
