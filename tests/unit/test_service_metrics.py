"""M08 metrics: what the services count, tested without a broker (fakes from the M05 tests)."""

import importlib.util
from pathlib import Path

import pytest

from services.alerts import core as alerts_core
from services.scorer import service

pytestmark = pytest.mark.unit

# the M05 fakes (tests have no package, so load the module by path)
_spec = importlib.util.spec_from_file_location(
    "scorer_service_fakes", Path(__file__).with_name("test_scorer_service.py")
)
_fakes = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_fakes)
THR, FakeConsumer, FakeProducer = _fakes.THR, _fakes.FakeConsumer, _fakes.FakeProducer
FakeRegistry, Msg, row, watcher = _fakes.FakeRegistry, _fakes.Msg, _fakes.row, _fakes.watcher


class Clock:
    t = 0.0

    def __call__(self):
        return self.t


def run(batch):
    w = watcher(FakeRegistry(), Clock())
    prod = FakeProducer()
    stats = service.run_once(
        FakeConsumer([batch]), prod, w, lambda: THR, decode=lambda m: m.value(), now_ms=lambda: 9
    )
    return stats, prod


def test_scorer_batch_reports_records_in_and_a_latency_per_score():
    rows = [row(i) for i in range(4)]
    rows[0]["replay_emit_ts_ms"] = None  # a record without the header: no latency, still counted
    stats, _ = run([Msg(i, r) for i, r in enumerate(rows)])
    assert stats.records_in == 4 and stats.scored == 4
    assert len(stats.latencies_ms) == 3
    assert all(isinstance(v, int) for v in stats.latencies_ms)


def test_scorer_records_in_counts_the_spec_mismatches_it_sent_to_the_dlq():
    batch = [Msg(i, row(i, spec=1 if i else 2)) for i in range(3)]  # tx 0 has another spec
    stats, prod = run(batch)
    assert stats.records_in == 3 and stats.scored == 2 and stats.spec_mismatch == 1
    assert len(prod.dlq) == 1


def test_alert_batch_results_add_per_bank_counts():
    a = alerts_core.BatchResult(alerts_created=2, alerts_by_bank={"A": 2}, records_in=5)
    b = alerts_core.BatchResult(alerts_created=3, alerts_by_bank={"A": 1, "B": 2}, records_in=7)
    a.add(b)
    assert a.alerts_by_bank == {"A": 3, "B": 2}
    assert a.alerts_created == 5 and a.records_in == 12
    assert b.alerts_by_bank == {"A": 1, "B": 2}  # the other is not changed


def test_a_pinned_model_version_ignores_the_alias(monkeypatch):
    import mlflow

    from services.scorer import main

    class Client:
        def get_model_version_by_alias(self, *a):
            raise AssertionError("a pinned scorer must not read the alias")

    monkeypatch.setattr(mlflow, "set_tracking_uri", lambda uri: None)
    monkeypatch.setattr(mlflow, "MlflowClient", lambda: Client())
    resolve, _ = main.mlflow_registry("champion", "http://x", lambda spec: [], pin_version="7")
    assert resolve() == "7"


def test_without_a_pin_the_alias_is_resolved(monkeypatch):
    import mlflow

    from services.scorer import main

    class Version:
        version = 12

    class Client:
        def get_model_version_by_alias(self, name, alias):
            assert alias == "champion"
            return Version()

    monkeypatch.setattr(mlflow, "set_tracking_uri", lambda uri: None)
    monkeypatch.setattr(mlflow, "MlflowClient", lambda: Client())
    resolve, _ = main.mlflow_registry("champion", "http://x", lambda spec: [])
    assert resolve() == "12"


def test_the_scorer_cli_has_the_pin_option_off_by_default():
    from services.scorer import main

    args = main.build_parser().parse_args([])
    assert args.model_version is None
    assert main.build_parser().parse_args(["--model-version", "5"]).model_version == "5"
