"""ml/promote.py: the promotion gate (M07 §3, rule 3: tests first).

All five checks must pass. The tolerances come from the manual: PR-AUC >= champion - 0.002 and
F1 at the bank thresholds >= champion - 0.005, so a pass means "not worse beyond the tolerance",
never "better".
"""

import dataclasses
from pathlib import Path

import numpy as np
import pytest
import xgboost as xgb
import yaml

from ml import promote, registry

pytestmark = pytest.mark.unit

CHAMPION = promote.GateEval(
    pr_auc=0.600, f1=0.500, spec_version=1, fx_version=1, infer_seconds=0.010, finite=True
)


def challenger(**changes) -> promote.GateEval:
    return dataclasses.replace(CHAMPION, **changes)


def failed(decision: promote.Decision) -> list[str]:
    return [c.name for c in decision.checks if not c.passed]


# --- decide ---------------------------------------------------------------------------------------


def test_a_better_model_is_promoted() -> None:
    d = promote.decide(CHAMPION, challenger(pr_auc=0.65, f1=0.55))
    assert d.promote and failed(d) == [] and d.reasons == []
    assert [c.name for c in d.checks] == [
        "pr_auc", "f1_at_bank_thresholds", "versions", "inference_time", "finite_scores",
    ]  # fmt: skip


def test_a_slightly_worse_model_inside_the_tolerance_passes() -> None:
    """A non-inferiority gate: this is why a pass is never reported as an improvement."""
    d = promote.decide(CHAMPION, challenger(pr_auc=0.600 - 0.002, f1=0.500 - 0.005))
    assert d.promote


@pytest.mark.parametrize(
    ("change", "name", "word"),
    [
        ({"pr_auc": 0.600 - 0.0021}, "pr_auc", "PR-AUC"),
        ({"f1": 0.500 - 0.0051}, "f1_at_bank_thresholds", "F1"),
        ({"spec_version": 2}, "versions", "spec_version"),
        ({"fx_version": 2}, "versions", "fx_version"),
        ({"infer_seconds": 0.0151}, "inference_time", "inference"),
        ({"finite": False}, "finite_scores", "NaN"),
    ],
)
def test_each_check_alone_rejects_and_says_why(change: dict, name: str, word: str) -> None:
    d = promote.decide(CHAMPION, challenger(**change))
    assert not d.promote and failed(d) == [name]
    assert len(d.reasons) == 1 and word in d.reasons[0]


def test_one_and_a_half_times_the_champions_time_still_passes() -> None:
    assert promote.decide(CHAMPION, challenger(infer_seconds=0.015)).promote


@pytest.mark.parametrize("metric", ["pr_auc", "f1"])
def test_a_metric_that_could_not_be_computed_fails_its_check(metric: str) -> None:
    for value in (None, float("nan")):
        d = promote.decide(CHAMPION, challenger(**{metric: value}))
        assert not d.promote


# --- rule 2: a seed-averaged challenger (D73) -----------------------------------------------------


def _members(pr: list[float], f1: list[float] | None = None) -> list[promote.GateEval]:
    f1 = f1 or [0.500] * len(pr)
    return [challenger(pr_auc=p, f1=f) for p, f in zip(pr, f1, strict=True)]


def test_the_gates_seeds_are_the_champions_and_the_next_four() -> None:
    assert promote.GATE_RULE == "2"
    assert promote.gate_seeds(0) == (0, 1, 2, 3, 4)
    assert promote.gate_seeds(7) == (7, 8, 9, 10, 11)


def test_the_challengers_metrics_are_the_means_over_the_seeds() -> None:
    got = promote.average_seeds(
        _members([0.58, 0.59, 0.60, 0.61, 0.63], [0.48, 0.49, 0.50, 0.51, 0.53]),
        infer_seconds=0.012,
    )
    assert got.pr_auc == pytest.approx(0.602) and got.f1 == pytest.approx(0.502)
    assert got.infer_seconds == 0.012 and got.finite is True
    assert (got.spec_version, got.fx_version) == (1, 1)


def test_one_seed_below_the_floor_does_not_reject_a_mean_that_is_above_it() -> None:
    mean = promote.average_seeds(_members([0.58, 0.61, 0.61, 0.61, 0.61]), infer_seconds=0.01)
    assert promote.decide(CHAMPION, mean).promote


def test_a_mean_below_the_floor_is_rejected_even_if_one_seed_is_above_it() -> None:
    mean = promote.average_seeds(_members([0.62, 0.59, 0.59, 0.59, 0.59]), infer_seconds=0.01)
    d = promote.decide(CHAMPION, mean)
    assert failed(d) == ["pr_auc"] and "mean" in d.reasons[0]


@pytest.mark.parametrize("count", [1, 4, 6])
def test_any_other_number_of_members_gets_no_verdict(count: int) -> None:
    with pytest.raises(RuntimeError, match="5"):
        promote.average_seeds(_members([0.6] * count), infer_seconds=0.01)


def test_one_non_finite_member_fails_the_finite_check_and_both_metrics() -> None:
    members = _members([0.61] * 5)
    members[3] = challenger(pr_auc=None, f1=None, finite=False)
    mean = promote.average_seeds(members, infer_seconds=0.01)
    assert mean.finite is False and mean.pr_auc is None and mean.f1 is None
    assert set(failed(promote.decide(CHAMPION, mean))) == {
        "pr_auc", "f1_at_bank_thresholds", "finite_scores",
    }  # fmt: skip


def test_members_of_different_versions_are_not_averaged() -> None:
    members = _members([0.61] * 5)
    members[2] = challenger(spec_version=2)
    with pytest.raises(RuntimeError, match="versions"):
        promote.average_seeds(members, infer_seconds=0.01)


def _record(seeds: list[int], registered: int = 0) -> dict:
    return {
        "gate_seeds": {
            "registered_seed": registered,
            "members": [
                {"seed": s, "artifact": None}
                if s == registered
                else {"seed": s, "artifact": f"gate_seeds/seed_{s}.ubj", "sha256": f"h{s}"}
                for s in seeds
            ],
        }
    }


def test_a_run_with_exactly_the_five_members_is_accepted() -> None:
    got = promote.seed_members(_record([0, 1, 2, 3, 4]), recipe_seed=0)
    assert [m["seed"] for m in got] == [0, 1, 2, 3, 4]


@pytest.mark.parametrize(
    "record",
    [
        {},  # a run from before rule 2: one seed, no verdict
        _record([0, 1, 2, 3]),
        _record([0, 1, 2, 3, 3]),
        _record([0, 1, 2, 3, 9]),  # a seed picked after the fact
        _record([0, 1, 2, 3, 4], registered=2),  # the served model is not chosen from the five
    ],
)
def test_other_members_are_refused(record: dict) -> None:
    with pytest.raises(RuntimeError):
        promote.seed_members(record, recipe_seed=0)


def test_a_member_file_must_be_the_one_the_run_recorded(tmp_path: Path) -> None:
    path = tmp_path / "seed_1.ubj"
    path.write_bytes(b"not what was trained")
    with pytest.raises(RuntimeError, match="sha256"):
        promote.check_member_file(path, "0" * 64)


def test_two_members_with_the_same_scores_mean_the_seed_did_not_vary() -> None:
    a, b = np.array([0.1, 0.2]), np.array([0.1, 0.3])
    promote.check_members_differ([a, b])
    with pytest.raises(RuntimeError, match="seed"):
        promote.check_members_differ([a, b, a.copy()])


def test_five_deliberately_weak_models_are_still_rejected_on_their_mean() -> None:
    champion = _evaluate(_train(60), 60)
    weak = promote.average_seeds([_evaluate(_train(5), 5)] * 5, infer_seconds=0.01)
    assert "pr_auc" in failed(promote.decide(champion, weak))


# --- evaluation on real boosters ------------------------------------------------------------------


def _data(n: int, seed: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    rng = np.random.default_rng(seed)
    x = rng.normal(size=(n, 6)).astype(np.float32)
    logit = 2.0 * x[:, 0] - 1.5 * x[:, 1] + x[:, 2] * x[:, 3] - 3.0
    y = (rng.random(n) < 1 / (1 + np.exp(-logit))).astype(np.int8)
    bank = np.where(rng.random(n) < 0.5, "A", "B")
    return x, y, bank


def _train(rounds: int) -> xgb.Booster:
    x, y, _ = _data(6000, 1)
    return xgb.train(
        {"objective": "binary:logistic", "max_depth": 4, "eta": 0.1, "seed": 0},
        xgb.DMatrix(x, y),
        num_boost_round=rounds,
    )


THRESHOLDS = {"A": 0.35, "B": 0.40}


def _evaluate(booster: xgb.Booster, rounds: int) -> promote.GateEval:
    x, y, bank = _data(4000, 2)
    return promote.evaluate(
        booster, rounds - 1, x, y, bank, THRESHOLDS, spec_version=1, fx_version=1,
        infer_seconds=0.01,
    )  # fmt: skip


def test_a_deliberately_worse_model_of_5_trees_is_rejected() -> None:
    champion, weak = _evaluate(_train(60), 60), _evaluate(_train(5), 5)
    d = promote.decide(champion, weak)
    assert not d.promote and "pr_auc" in failed(d)
    assert promote.decide(weak, champion).promote  # and the other way round it is promoted


def test_f1_uses_each_rows_own_bank_threshold() -> None:
    x = np.zeros((4, 1), dtype=np.float32)
    y = np.array([1, 1, 0, 0])
    bank = np.array(["A", "B", "A", "B"])
    got = promote.f1_at(y, np.array([0.5, 0.5, 0.5, 0.1]), bank, {"A": 0.4, "B": 0.6})
    # alerts: A 0.5 (tp), B 0.5 below 0.6 (fn), A 0.5 (fp), B 0.1 no
    assert got == pytest.approx(2 * 1 / (2 * 1 + 1 + 1))
    assert len(x) == 4


def test_a_bank_without_a_threshold_is_an_error() -> None:
    with pytest.raises(KeyError, match="C"):
        promote.f1_at(np.array([1]), np.array([0.9]), np.array(["C"]), {"A": 0.4})


def test_non_finite_scores_are_reported_not_crashed_on() -> None:
    class Broken:
        def inplace_predict(self, x, **_kw):
            out = np.full(len(x), 0.2)
            out[3] = np.nan
            return out

    x, y, bank = _data(100, 3)
    got = promote.evaluate(
        Broken(), 0, x, y, bank, THRESHOLDS, spec_version=1, fx_version=1, infer_seconds=0.01
    )
    assert got.finite is False and got.pr_auc is None and got.f1 is None


# --- timing ---------------------------------------------------------------------------------------


def test_timing_alternates_the_two_models_and_takes_medians() -> None:
    calls: list[str] = []
    now = [0.0]
    cost = {"champion": iter([9, 1, 2, 30, 2, 2]), "challenger": iter([9, 3, 3, 3, 40, 3])}

    def runner(name: str):
        def run() -> None:
            calls.append(name)
            now[0] += next(cost[name])

        return run

    got = promote.time_pair(
        runner("champion"), runner("challenger"), repeats=5, clock=lambda: now[0]
    )
    assert calls[:2] == ["champion", "challenger"]  # one warm-up each, not counted
    assert calls[2:6] == ["champion", "challenger", "challenger", "champion"]
    assert got.champion_median == 2 and got.challenger_median == 3
    assert len(got.champion) == len(got.challenger) == 5


# --- thresholds -----------------------------------------------------------------------------------


def _thr_file(tmp_path: Path, model_version: str) -> Path:
    path = tmp_path / "thresholds_hi_small.yaml"
    banks = {b: {"f1_optimal": {"threshold": v}} for b, v in THRESHOLDS.items()}
    path.write_text(
        yaml.safe_dump(
            {"meta": {"dataset": "hi_small", "model_version": model_version}, "banks": banks}
        )
    )
    return path


def test_yaml_thresholds_are_only_used_for_the_model_they_were_tuned_for(tmp_path: Path) -> None:
    assert promote.thresholds_from_yaml(_thr_file(tmp_path, "3"), "3") == THRESHOLDS
    with pytest.raises(RuntimeError, match="tuned for"):
        promote.thresholds_from_yaml(_thr_file(tmp_path, "3"), "7")


# --- applying the decision ------------------------------------------------------------------------


class Version:
    def __init__(self, version: str, tags: dict) -> None:
        self.version, self.tags = version, tags


class FakeClient:
    def __init__(self, versions: dict[str, dict] | None = None) -> None:
        self.aliases: list[tuple[str, str, str]] = []
        self.versions = {v: dict(t) for v, t in (versions or {}).items()}

    def set_registered_model_alias(self, name: str, alias: str, version: str) -> None:
        self.aliases.append((name, alias, version))

    def set_model_version_tag(self, name: str, version: str, key: str, value: str) -> None:
        self.versions.setdefault(version, {})[key] = value

    def get_model_version(self, name: str, version: str) -> Version:
        return Version(version, self.versions.get(version, {}))

    def search_model_versions(self, filter_string: str) -> list[Version]:
        return [Version(v, t) for v, t in self.versions.items()]


PASS = promote.decide(CHAMPION, challenger(pr_auc=0.7))
FAIL = promote.decide(CHAMPION, challenger(pr_auc=0.1, spec_version=2))


def _apply(client, decision, *, dry_run=False, hold=False) -> None:
    promote.apply(client, "7", decision, champion_version="3", dry_run=dry_run, hold=hold)


def test_promote_moves_only_serving_alias() -> None:
    """champion_hi_small stays on v3: M02 and M06 verify against it (D50)."""
    client = FakeClient()
    _apply(client, PASS)
    assert client.aliases == [(registry.MODEL_NAME, "champion", "7")]
    assert client.versions["7"] == {"gate": "passed", "gate_champion": "3", "gate_rule": "2"}
    assert not any(alias.startswith("champion_") for _, alias, _ in client.aliases)


def test_a_rejection_keeps_the_champion_and_logs_the_reasons_as_tags() -> None:
    client = FakeClient()
    _apply(client, FAIL)
    assert client.aliases == []
    tags = client.versions["7"]
    assert tags["gate"] == "rejected" and tags["gate_champion"] == "3"
    assert "PR-AUC" in tags["gate_reasons"] and "spec_version" in tags["gate_reasons"]


def test_a_dry_run_changes_nothing_in_the_registry() -> None:
    client = FakeClient()
    _apply(client, PASS, dry_run=True)
    assert client.aliases == [] and client.versions == {}


def test_a_held_pass_records_the_verdict_and_moves_nothing() -> None:
    client = FakeClient()
    _apply(client, PASS, hold=True)
    assert client.aliases == [] and client.versions["7"]["gate"] == "passed"


# --- one verdict ----------------------------------------------------------------------------------


@pytest.mark.parametrize("verdict", ["passed", "rejected"])
def test_a_version_with_a_verdict_cannot_be_gated_again(verdict: str) -> None:
    """Check 4 is a timing: rerunning until it passes would be loosening the gate by retry."""
    client = FakeClient({"7": {"gate": verdict, "gate_champion": "3", "content_sha256": "h"}})
    with pytest.raises(RuntimeError, match="already has a verdict"):
        promote.refuse_a_second_verdict(client, "7", "h", "3")


def test_retraining_the_same_set_does_not_buy_another_try() -> None:
    """The same rows and recipe give the same trees: a new version number is not a new model."""
    verdict = {"gate": "rejected", "gate_champion": "3", "gate_rule": "2", "content_sha256": "h"}
    client = FakeClient({"6": verdict, "7": {}})
    with pytest.raises(RuntimeError, match="version 6"):
        promote.refuse_a_second_verdict(client, "7", "h", "3")


@pytest.mark.parametrize(
    "other",
    [
        {"gate": "rejected", "gate_champion": "3", "gate_rule": "2", "content_sha256": "other"},
        {"gate": "rejected", "gate_champion": "5", "gate_rule": "2", "content_sha256": "h"},
        {"content_sha256": "h", "gate_champion": "3", "gate_rule": "2"},  # a preview: no verdict
        # a verdict under rule 1 (no gate_rule tag) does not block one under rule 2 (D73)
        {"gate": "rejected", "gate_champion": "3", "content_sha256": "h"},
    ],
)
def test_other_rows_or_another_champion_or_a_preview_do_not_block(other: dict) -> None:
    promote.refuse_a_second_verdict(FakeClient({"6": other, "7": {}}), "7", "h", "3")


def test_a_real_gate_never_overwrites_a_record_and_previews_keep_every_run(tmp_path: Path) -> None:
    real = promote.gate_path(tmp_path, dry_run=False, stamp="20260101T000000Z")
    assert real == tmp_path / "gate.json"
    real.write_text("{}")
    with pytest.raises(RuntimeError, match="gate.json"):
        promote.gate_path(tmp_path, dry_run=False, stamp="20260101T000100Z")
    a = promote.gate_path(tmp_path, dry_run=True, stamp="20260101T000000Z")
    a.write_text("{}")
    assert promote.gate_path(tmp_path, dry_run=True, stamp="20260101T000100Z") != a


# --- the swap guard -------------------------------------------------------------------------------


def test_the_alias_is_held_while_the_swap_guard_is_unwritten(tmp_path: Path) -> None:
    """Moving the alias without it makes a running alert service stop (D59)."""
    service = tmp_path / "service.py"
    service.write_text("x = 1\n# TODO(human) [M07, D60]: refuse the swap\n")
    assert promote.swap_guard_written(service) is False
    service.write_text("x = 1\n")
    assert promote.swap_guard_written(service) is True


HELD = {
    "promote": True, "held": True, "serving_alias_moved": False,
    "champion": {"model_version": "3"}, "challenger": {"model_version": "7"},
}  # fmt: skip


def test_a_held_pass_is_moved_later_without_evaluating_again() -> None:
    client = FakeClient({"7": {"gate": "passed", "gate_champion": "3"}})
    doc = promote.move_held(client, dict(HELD), serving="3", guard_written=True)
    assert client.aliases == [(registry.MODEL_NAME, "champion", "7")]
    assert doc["serving_alias_moved"] is True and doc["held"] is False


@pytest.mark.parametrize(
    ("changes", "serving", "guard", "tag", "word"),
    [
        ({}, "3", False, "passed", "swap guard"),
        ({"promote": False}, "3", True, "passed", "did not pass"),
        ({"serving_alias_moved": True}, "3", True, "passed", "already"),
        ({}, "5", True, "passed", "serving"),  # another model took over since the verdict
        ({}, "3", True, "rejected", "verdict"),
    ],
)
def test_a_held_pass_is_not_moved_when_anything_has_changed(
    changes: dict, serving: str, guard: bool, tag: str, word: str
) -> None:
    client = FakeClient({"7": {"gate": tag}})
    with pytest.raises(RuntimeError, match=word):
        promote.move_held(client, {**HELD, **changes}, serving=serving, guard_written=guard)
    assert client.aliases == []
