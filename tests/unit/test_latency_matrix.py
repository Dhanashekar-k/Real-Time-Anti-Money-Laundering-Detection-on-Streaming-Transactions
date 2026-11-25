"""eval/m05_latency_matrix.py: cell definitions come from the MEASURED sustained rate (D59)."""

import pytest

from eval import m05_latency_matrix as M

pytestmark = pytest.mark.unit


def test_a_cell_rate_is_a_factor_of_the_sustained_rate_and_messages_follow_the_duration():
    c = M.parse_cell("eos-5s-0.9x", sustained=2000, seconds=300)
    assert (c["mode"], c["ckpt"], c["rate"], c["messages"]) == ("eos", "5s", 1800, 540_000)
    assert c["warmed"] is False and c["saturated_by_design"] is False


def test_an_over_driven_cell_is_flagged_saturated_by_design():
    c = M.parse_cell("eos-5s-0.9x-p1", sustained=2000, seconds=300)
    assert c["rate"] == 6000 and c["saturated_by_design"] is True


def test_a_parallelism_one_cell_is_the_way_to_saturate_below_the_generators_ceiling():
    c = M.parse_cell("eos-5s-0.9x-p1", sustained=4000, seconds=120)
    assert (c["rate"], c["parallelism"], c["saturated_by_design"]) == (3600, 1, True)
    assert M.parse_cell("eos-5s-0.9x", 4000, 120)["parallelism"] is None


def test_a_warmed_cell_is_marked():
    assert M.parse_cell("eos-5s-0.9x-warm", 2000, 300)["warmed"] is True


@pytest.mark.parametrize("bad", ["xyz-5s-0.9x", "eos-5-0.9x", "eos-5s-0.9", "eos-5s"])
def test_a_malformed_cell_is_refused(bad):
    with pytest.raises(ValueError):
        M.parse_cell(bad, 2000, 300)


def test_the_manual_columns_are_listed_with_their_offered_rate_and_marked_not_run():
    cols = M.manual_columns(per_day_rows=1_114_921, sustained=2000)
    assert cols["1440x"]["offered_msgs_per_s"] == pytest.approx(18_582, rel=1e-3)
    assert cols["1440x"]["multiple_of_sustained"] == pytest.approx(9.29, abs=0.01)
    assert cols["10000x"]["offered_msgs_per_s"] > cols["1440x"]["offered_msgs_per_s"]
    assert all("not measured" in c["status"] for c in cols.values())
    assert cols["asap"]["offered_msgs_per_s"] is None


def test_the_default_cells_are_the_agreed_five_plus_the_warmed_run():
    labels = M.DEFAULT_CELLS.split(",")
    assert labels == [
        "eos-1s-0.9x", "eos-5s-0.9x", "eos-10s-0.9x", "alo-5s-0.9x", "eos-5s-0.9x-p1",
        "eos-5s-0.9x-warm",
    ]  # fmt: skip
