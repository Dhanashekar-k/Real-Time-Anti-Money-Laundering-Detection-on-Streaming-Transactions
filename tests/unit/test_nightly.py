"""ops/nightly.py: the one step list behind `make retrain` and the train_nightly DAG (M07)."""

import json
import sys

import pytest

from ops import nightly

pytestmark = pytest.mark.unit


class FakeRun:
    def __init__(self, outputs: dict[str, str], fail: str | None = None) -> None:
        self.outputs, self.fail, self.calls = outputs, fail, []

    def __call__(self, command: list[str]) -> str:
        self.calls.append(command)
        module = command[2]
        if module == self.fail:
            raise RuntimeError(f"{module} failed")
        return self.outputs[module]


OUTPUTS = {
    "batch.spark.build_training_set": 'spark noise\n{"build_id": "b1", "rows": 3}\n',
    "ml.retrain": 'noise {not json\n{"run_dir": "/r/b1", "model_version": "6"}\n',
    "ml.promote": '{"event": "not_promoted", "reasons": ["x"]}\n',
}


def test_the_three_steps_run_in_order_and_hand_their_outputs_on() -> None:
    run = FakeRun(OUTPUTS)
    out = nightly.train_nightly("2022-09-08", run=run, db="aml_m07_hi_small")
    assert [c[2] for c in run.calls] == [
        "batch.spark.build_training_set", "ml.retrain", "ml.promote",
    ]  # fmt: skip
    assert all(c[:2] == [sys.executable, "-m"] for c in run.calls)
    build, retrain, promote = run.calls
    assert build[build.index("--as-of") + 1] == "2022-09-08"
    assert build[build.index("--label-delay-days") + 1] == "2"
    assert build[build.index("--db") + 1] == "aml_m07_hi_small"
    assert retrain[retrain.index("--build-id") + 1] == "b1"
    assert promote[promote.index("--run-dir") + 1] == "/r/b1"
    assert promote[promote.index("--db") + 1] == "aml_m07_hi_small"
    assert out["notify"]["event"] == "not_promoted"
    assert out["build_id"] == "b1" and out["model_version"] == "6"


def test_test_access_and_dry_run_are_off_unless_asked_for() -> None:
    run = FakeRun(OUTPUTS)
    nightly.train_nightly("2022-09-08", run=run)
    assert not any("--test-access" in c or "--dry-run" in c or "--db" in c for c in run.calls)
    run = FakeRun(OUTPUTS)
    nightly.train_nightly("2022-09-10", run=run, test_access=True, dry_run=True)
    build, retrain, promote = run.calls
    assert "--test-access" in build and "--test-access" in retrain
    assert "--test-access" not in promote  # the gate reads no test row
    assert "--dry-run" in promote and "--dry-run" not in build + retrain


def test_a_failed_step_stops_the_chain() -> None:
    run = FakeRun(OUTPUTS, fail="ml.retrain")
    with pytest.raises(RuntimeError):
        nightly.train_nightly("2022-09-08", run=run)
    assert [c[2] for c in run.calls] == ["batch.spark.build_training_set", "ml.retrain"]


def test_the_result_line_is_the_last_json_object_printed() -> None:
    assert nightly.last_json('x\n{"a": 1}\n{"b": 2}\ntail\n') == {"b": 2}
    assert nightly.last_json("[Stage 1:>  (0 + 1) / 1]   " + json.dumps({"c": 3})) == {"c": 3}
    with pytest.raises(RuntimeError, match="no result line"):
        nightly.last_json("nothing here\n")


@pytest.mark.parametrize("bad", ["2022-9-8", "yesterday", "2022-09-08; echo injected", ""])
def test_as_of_must_be_a_date(bad: str) -> None:
    run = FakeRun(OUTPUTS)
    with pytest.raises(ValueError):
        nightly.train_nightly(bad, run=run)
    assert run.calls == []
