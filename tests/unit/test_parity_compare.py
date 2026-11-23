"""M04: the comparator behind `make parity` (eval/m04_parity.py).

A parity run is only worth what its comparator can see, so it is tested on small hand-made tables
where every answer can be counted: a comparator that cannot see a one-bit difference, a null against
a value or a duplicated row would print 100% for a broken job. The gate is D56: every row fully
equal, floats compared bit for bit, the row sets identical.
"""

import io
import math
import struct

import fastavro
import numpy as np
import pytest

from eval.m04_parity import (
    Vectors,
    compare,
    decode_feature_vector_messages,
    is_d42_candidate,
    rounds_near_boundary,
)

pytestmark = pytest.mark.unit

NAMES = ["log10_amount_paid_usd", "s_out_count_1h", "s_pass_through_ratio_1h"]


def vec(ids: list[int], rows: list[list[float | None]], cents: list[int] | None = None) -> Vectors:
    values = np.array([[0.0 if v is None else v for v in row] for row in rows], dtype=np.float64)
    null = np.array([[v is None for v in row] for row in rows], dtype=bool)
    return Vectors(
        tx_id=np.array(ids, dtype=np.int64),
        values=values.reshape(len(ids), len(NAMES)),
        null=null.reshape(len(ids), len(NAMES)),
        amount_paid_usd_cents=None if cents is None else np.array(cents, dtype=np.int64),
    )


def report(flink: Vectors, spark: Vectors) -> dict:
    return compare(flink, spark, NAMES)


# --- the pass case ---------------------------------------------------------------------------


def test_identical_tables_pass() -> None:
    rows = [[1.5, 3.0, None], [2.0, 0.0, 0.25]]
    r = report(vec([1, 2], rows), vec([1, 2], rows))
    assert r["rows_compared"] == 2 and r["rows_fully_equal"] == 2
    assert r["passed"] is True
    assert r["missing_in_flink"]["count"] == 0 and r["extra_in_flink"]["count"] == 0
    assert r["per_feature_mismatches"] == {} and r["first_diffs"] == []


def test_row_order_does_not_matter() -> None:
    a = vec([2, 1], [[2.0, 0.0, 0.25], [1.5, 3.0, None]])
    b = vec([1, 2], [[1.5, 3.0, None], [2.0, 0.0, 0.25]])
    assert report(a, b)["passed"] is True


# --- what must be seen -----------------------------------------------------------------------


def test_a_one_bit_difference_is_a_mismatch() -> None:
    x = 0.1 + 0.2
    y = float(np.nextafter(x, 1.0))  # one ulp away
    r = report(vec([1], [[x, 1.0, 0.5]]), vec([1], [[y, 1.0, 0.5]]))
    assert r["passed"] is False
    assert r["rows_fully_equal"] == 0
    assert r["per_feature_mismatches"] == {"log10_amount_paid_usd": 1}
    assert r["first_diffs"][0]["feature"] == "log10_amount_paid_usd"
    assert r["first_diffs"][0]["category"] == "within_1e-12"  # reported, never accepted


def test_null_against_a_value_is_a_mismatch_both_ways() -> None:
    a = report(vec([1], [[1.0, 1.0, None]]), vec([1], [[1.0, 1.0, 0.0]]))
    b = report(vec([1], [[1.0, 1.0, 0.0]]), vec([1], [[1.0, 1.0, None]]))
    for r in (a, b):
        assert r["passed"] is False
        assert r["per_feature_mismatches"] == {"s_pass_through_ratio_1h": 1}
        assert r["first_diffs"][0]["category"] == "null_vs_value"


def test_null_against_null_is_equal_whatever_the_placeholder_value_underneath() -> None:
    a = vec([1], [[1.0, 1.0, None]])
    b = vec([1], [[1.0, 1.0, None]])
    a.values[0, 2] = 123.0  # the stored number under a null mask must be ignored
    assert report(a, b)["passed"] is True


def test_a_large_difference_is_a_value_diff() -> None:
    r = report(vec([1], [[1.0, 4.0, 0.5]]), vec([1], [[1.0, 5.0, 0.5]]))
    assert r["first_diffs"][0]["category"] == "value"
    assert r["first_diffs"][0]["flink"] == 4.0 and r["first_diffs"][0]["spark"] == 5.0


def test_the_sign_of_zero_is_a_difference_but_is_labelled() -> None:
    r = report(vec([1], [[1.0, -0.0, 0.5]]), vec([1], [[1.0, 0.0, 0.5]]))
    assert r["passed"] is False  # D56: bit for bit
    assert r["first_diffs"][0]["category"] == "sign_of_zero"


def test_missing_and_extra_rows_fail_the_gate() -> None:
    flink = vec([1, 3], [[1.0, 1.0, 1.0], [1.0, 1.0, 1.0]])
    spark = vec([1, 2], [[1.0, 1.0, 1.0], [1.0, 1.0, 1.0]])
    r = report(flink, spark)
    assert r["passed"] is False
    assert r["missing_in_flink"] == {"count": 1, "examples": [2]}
    assert r["extra_in_flink"] == {"count": 1, "examples": [3]}
    assert r["rows_compared"] == 1 and r["rows_fully_equal"] == 1


def test_a_duplicated_tx_id_fails_even_when_the_copies_agree() -> None:
    row = [1.0, 1.0, 1.0]
    r = report(vec([1, 1], [row, row]), vec([1], [row]))
    assert r["passed"] is False
    assert r["duplicate_rows_in_flink"] == 1
    assert r["rows_fully_equal"] == 1


def test_duplicates_that_disagree_are_counted_as_conflicting() -> None:
    r = report(vec([1, 1], [[1.0, 1.0, 1.0], [1.0, 2.0, 1.0]]), vec([1], [[1.0, 1.0, 1.0]]))
    assert r["duplicate_rows_in_flink"] == 1 and r["duplicate_ids_with_different_values"] == 1


def test_an_empty_flink_output_fails_and_does_not_divide_by_zero() -> None:
    r = report(vec([], []), vec([1], [[1.0, 1.0, 1.0]]))
    assert r["passed"] is False and r["rows_compared"] == 0
    assert r["pct_rows_fully_equal"] is None
    assert r["missing_in_flink"]["count"] == 1


def test_first_diffs_are_capped_at_twenty() -> None:
    n = 50
    flink = vec(list(range(n)), [[1.0, 1.0, 1.0]] * n)
    spark = vec(list(range(n)), [[1.0, 2.0, 1.0]] * n)
    r = report(flink, spark)
    assert len(r["first_diffs"]) == 20
    assert r["per_feature_mismatches"] == {"s_out_count_1h": n}
    assert r["first_diffs"][0]["tx_id"] == 0  # in tx_id order


def test_percent_is_computed_from_the_counts() -> None:
    flink = vec([1, 2, 3, 4], [[1.0, 1.0, 1.0]] * 3 + [[9.0, 1.0, 1.0]])
    spark = vec([1, 2, 3, 4], [[1.0, 1.0, 1.0]] * 4)
    r = report(flink, spark)
    assert r["rows_fully_equal"] == 3 and r["pct_rows_fully_equal"] == 75.0


def test_the_feature_count_must_match_the_names() -> None:
    with pytest.raises(ValueError, match="features"):
        compare(vec([1], [[1.0, 1.0, 1.0]]), vec([1], [[1.0, 1.0, 1.0]]), NAMES[:2])


# --- the one named mismatch source (D42) ----------------------------------------------------


def test_a_value_on_a_rounding_boundary_is_near_it() -> None:
    # 5e-7 as a double is 4.99999999999999977e-7: within one ulp of the 6th place's half-way point
    assert rounds_near_boundary(5e-7)
    assert rounds_near_boundary(1.0000005)  # also a half-way value


def test_a_typical_value_is_not_near_a_boundary() -> None:
    assert not rounds_near_boundary(2.094995)
    assert not rounds_near_boundary(0.30103)


def test_d42_candidate_needs_a_one_step_difference_and_a_near_boundary_value() -> None:
    # cents 0 -> x = log10(1) = 0: nowhere near a boundary
    assert not is_d42_candidate(0, 0.0, 1e-6)
    # a one-step difference on a typical value is NOT explained by D42
    assert not is_d42_candidate(12345, 2.094995, 2.094996)
    # a large difference is never D42
    assert not is_d42_candidate(12345, 2.0, 3.0)


def test_d42_candidate_is_recognised_when_x_sits_on_the_boundary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # force log10 to return a value on a boundary so the rule can be shown to fire
    monkeypatch.setattr(math, "log10", lambda _v: 5e-7)
    assert is_d42_candidate(1, 0.0, 1e-6)
    assert is_d42_candidate(1, 1e-6, 0.0)
    assert not is_d42_candidate(1, 0.0, 3e-6)  # two steps apart


def test_the_comparator_labels_a_d42_candidate_but_still_fails_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(math, "log10", lambda _v: 5e-7)
    r = report(
        vec([1], [[0.0, 1.0, 0.5]], cents=[1]),
        vec([1], [[1e-6, 1.0, 0.5]]),
    )
    assert r["passed"] is False
    assert r["first_diffs"][0]["category"] == "d42_candidate"
    assert r["d42_candidates"] == 1


# --- decoding what Flink wrote ---------------------------------------------------------------


def _frame(record: dict, schema: dict, schema_id: int = 7) -> bytes:
    buf = io.BytesIO()
    buf.write(b"\x00" + struct.pack(">I", schema_id))
    fastavro.schemaless_writer(buf, schema, record)
    return buf.getvalue()


def _schema() -> dict:
    import json
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "contracts" / "feature_vector.avsc"
    return fastavro.parse_schema(json.loads(path.read_text()))


def _record(tx_id: int, values: list[float | None]) -> dict:
    return {
        "tx_id": tx_id,
        "bank_id": "A",
        "event_ts_ms": 1,
        "sender_key": "a:1",
        "receiver_key": "b:2",
        "amount_paid_usd_cents": 12345,
        "spec_version": 1,
        "values": values,
        "replay_emit_ts_ms": None,
        "connector_ts_ms": 2,
        "features_ts_ms": 3,
    }


def test_decoding_reads_ids_values_nulls_and_cents() -> None:
    schema = _schema()
    msgs = [
        _frame(_record(5, [1.5, None, 3.0]), schema),
        _frame(_record(6, [0.0, 2.0, None]), schema),
    ]
    v = decode_feature_vector_messages(msgs, n_features=3)
    assert v.tx_id.tolist() == [5, 6]
    assert v.null.tolist() == [[False, True, False], [False, False, True]]
    assert v.values[0, 0] == 1.5 and v.values[1, 1] == 2.0
    assert v.amount_paid_usd_cents.tolist() == [12345, 12345]


def test_decoding_refuses_a_vector_of_the_wrong_length() -> None:
    schema = _schema()
    with pytest.raises(ValueError, match="values"):
        decode_feature_vector_messages([_frame(_record(5, [1.0, 2.0]), schema)], n_features=3)


def test_decoding_refuses_a_message_without_the_confluent_frame() -> None:
    with pytest.raises(ValueError, match="frame"):
        decode_feature_vector_messages([b"\x01abc"], n_features=3)


def test_decoding_nothing_gives_an_empty_table() -> None:
    v = decode_feature_vector_messages([], n_features=3)
    assert v.tx_id.shape == (0,) and v.values.shape == (0, 3)


# --- merging the reports of tx_id ranges -----------------------------------------------------


def test_merging_ranges_adds_counts_and_keeps_the_gate_strict() -> None:
    from eval.m04_parity import merge_reports

    good = report(vec([1, 2], [[1.0, 1.0, 1.0]] * 2), vec([1, 2], [[1.0, 1.0, 1.0]] * 2))
    bad = report(vec([10, 11], [[1.0, 4.0, 1.0]] * 2), vec([10, 11], [[1.0, 5.0, 1.0]] * 2))
    merged = merge_reports([good, bad])
    assert merged["rows_compared"] == 4 and merged["rows_fully_equal"] == 2
    assert merged["pct_rows_fully_equal"] == 50.0
    assert merged["per_feature_mismatches"] == {"s_out_count_1h": 2}
    assert merged["categories"] == {"value": 2}
    assert merged["passed"] is False
    assert [d["tx_id"] for d in merged["first_diffs"]] == [10, 11]


def test_merging_all_good_ranges_passes() -> None:
    from eval.m04_parity import merge_reports

    a = report(vec([1], [[1.0, 1.0, 1.0]]), vec([1], [[1.0, 1.0, 1.0]]))
    b = report(vec([5], [[2.0, 2.0, 2.0]]), vec([5], [[2.0, 2.0, 2.0]]))
    assert merge_reports([a, b])["passed"] is True


def test_a_missing_row_in_one_range_fails_the_merge() -> None:
    from eval.m04_parity import merge_reports

    a = report(vec([1], [[1.0, 1.0, 1.0]]), vec([1], [[1.0, 1.0, 1.0]]))
    b = report(vec([], []), vec([5], [[2.0, 2.0, 2.0]]))
    merged = merge_reports([a, b])
    assert merged["passed"] is False and merged["missing_in_flink"] == {"count": 1, "examples": [5]}


def test_id_chunks_cover_the_range_exactly_once() -> None:
    from eval.m04_parity import id_chunks

    chunks = list(id_chunks(10, 25, size=10))
    assert chunks == [(10, 20), (20, 25)]
    assert list(id_chunks(5, 5)) == []
