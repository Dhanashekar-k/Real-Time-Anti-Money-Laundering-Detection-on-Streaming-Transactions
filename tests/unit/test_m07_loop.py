"""The minimum closed loop's helpers (M07, D72): which case, the degraded challenger's rows, and
the serving-alias move that goes ahead without the scorer's swap guard."""

import numpy as np
import pytest

from eval import m07_degraded, m07_loop
from ml import registry
from ops import m07_move_without_guard as override

pytestmark = pytest.mark.unit


# --- the case: chosen by a fixed rule that reads no outcome ---------------------------------------


def test_the_case_is_the_lowest_passing_id_of_the_earliest_day() -> None:
    cases = [(30, "2022-09-09"), (22, "2022-09-08"), (15, "2022-09-08"), (12, "2022-09-08")]
    tried = []

    def passes(case_id: int) -> bool:
        tried.append(case_id)
        return case_id != 15

    assert m07_loop.choose_case(cases, passes, skip={12}) == (22, "2022-09-08")
    assert tried == [15, 22]  # in order, skipping 12, and never on to a later day


def test_no_passing_draft_on_the_first_day_is_an_error_not_a_later_day() -> None:
    cases = [(15, "2022-09-08"), (30, "2022-09-09")]
    with pytest.raises(RuntimeError, match="2022-09-08"):
        m07_loop.choose_case(cases, lambda c: c == 30, skip=set())


def test_the_synthetic_decision_is_fixed() -> None:
    assert m07_loop.DECISION == ("escalate", "other_suspicious")
    assert m07_loop.REVIEWER == "synthetic-analyst"


# --- the degraded challenger's rows ---------------------------------------------------------------


def test_the_kept_rows_depend_on_the_id_alone_and_repeat() -> None:
    ids = np.arange(100_000)
    mask = m07_degraded.keep(ids, 0.01)
    assert 0.007 < mask.mean() < 0.013
    assert np.array_equal(mask, m07_degraded.keep(ids, 0.01))
    shuffled = ids[::-1]
    assert np.array_equal(m07_degraded.keep(shuffled, 0.01), mask[::-1])


# --- the move without the swap guard --------------------------------------------------------------


class Client:
    def __init__(self, verdict: str = "passed") -> None:
        self.verdict, self.aliases, self.tags = verdict, {}, {}

    def get_model_version(self, name, version):
        return type("V", (), {"tags": {"gate": self.verdict}})()

    def set_registered_model_alias(self, name, alias, version):
        self.aliases[alias] = version

    def set_model_version_tag(self, name, version, key, value):
        self.tags[(version, key)] = value


def held_doc(**over) -> dict:
    return {
        "promote": True, "held": True, "serving_alias_moved": False,
        "champion": {"model_version": "3"}, "challenger": {"model_version": "8"}, **over,
    }  # fmt: skip


def _move(client: Client, doc: dict, **over) -> dict:
    kw = {"serving": "3", "guard_written": False, "running": [], "reason": "owner said so", **over}
    return override.move_without_guard(client, doc, **kw)


def test_the_move_is_recorded_as_made_without_the_guard() -> None:
    client = Client()
    out = _move(client, held_doc())
    assert client.aliases == {registry.SCORER_ALIAS: "8"}
    assert out["serving_alias_moved"] and not out["held"]
    assert out["moved_without_swap_guard"]["reason"] == "owner said so"
    assert client.tags[("8", "moved_without_swap_guard")] == "owner said so"


@pytest.mark.parametrize(
    ("over", "match"),
    [
        ({"running": ["alerts"]}, "running"),
        ({"reason": "  "}, "reason"),
        ({"guard_written": True}, "--move-held"),
        ({"serving": "5"}, "no longer applies"),
    ],
)
def test_the_override_refuses(over: dict, match: str) -> None:
    client = Client()
    with pytest.raises(RuntimeError, match=match):
        _move(client, held_doc(), **over)
    assert client.aliases == {} and client.tags == {}


@pytest.mark.parametrize(
    ("doc", "verdict"),
    [
        (held_doc(promote=False, held=False), "rejected"),
        (held_doc(), "rejected"),
        (held_doc(serving_alias_moved=True), "passed"),
    ],
)
def test_the_override_keeps_every_other_rule_of_a_held_move(doc: dict, verdict: str) -> None:
    client = Client(verdict)
    with pytest.raises(RuntimeError):
        _move(client, doc)
    assert client.aliases == {}


# --- the report takes the loop's verdict as it came, and refuses anything that is not a verdict ---

PASS = {"dry_run": False, "promote": True, "reasons": []}
REJECT = {"dry_run": False, "promote": False, "reasons": ["r"]}


@pytest.mark.parametrize(
    ("loop", "degraded"),
    [
        ({**PASS, "dry_run": True}, REJECT),
        (PASS, {**REJECT, "dry_run": True}),
        ({**REJECT, "reasons": []}, REJECT),
        (PASS, PASS),
        (REJECT, {**REJECT, "reasons": []}),
    ],
)
def test_the_report_refuses_previews_and_a_degraded_model_that_passed(
    loop: dict, degraded: dict
) -> None:
    with pytest.raises(RuntimeError):
        m07_loop.check_verdicts(loop, degraded)


@pytest.mark.parametrize(("loop", "outcome"), [(PASS, "passed"), (REJECT, "rejected")])
def test_the_loops_own_verdict_is_reported_whichever_it_is(loop: dict, outcome: str) -> None:
    assert m07_loop.check_verdicts(loop, REJECT) == outcome


def test_a_rejected_challenger_must_not_have_moved_the_serving_alias() -> None:
    m07_loop.check_serving("rejected", "3", "3")
    m07_loop.check_serving("passed", "3", "8")
    with pytest.raises(RuntimeError, match="serving alias"):
        m07_loop.check_serving("rejected", "3", "8")


def test_seed_spread_comes_from_the_champions_own_training_record() -> None:
    seeds = [{"seed": i, "val_pr_auc": v} for i, v in enumerate((0.61, 0.59, 0.62))]
    record = {
        "selection": {"variant": "u"},
        "variants": {"u": {"seeds": seeds, "val_pr_auc_mean_std": [0.6067, 0.0125]}},
    }
    got = m07_loop.seed_spread(record)
    assert (got["seeds"], got["min"], got["max"], got["std"]) == (3, 0.59, 0.62, 0.0125)
