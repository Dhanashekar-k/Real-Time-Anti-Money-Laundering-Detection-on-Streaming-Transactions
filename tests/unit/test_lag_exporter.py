"""ops/lag_exporter.py: lag arithmetic and the Prometheus output, without a broker."""

import pytest

from ops import lag_exporter as le

pytestmark = pytest.mark.unit

SNAP = {
    "marks": {("tx.scores", 0): (0, 100), ("tx.scores", 1): (10, 50)},
    "rows": [
        ("alerts", "tx.scores", 0, 90, 10),
        ("alerts", "tx.scores", 1, 50, 0),
    ],
}


def test_lag_is_high_minus_committed_and_never_negative():
    assert le.lag(100, 0, 90) == 10
    assert le.lag(100, 0, 100) == 0
    assert le.lag(100, 0, 120) == 0


def test_a_group_without_a_commit_owes_the_whole_partition():
    assert le.lag(50, 10, None) == 40
    assert le.lag(50, 10, -1001) == 40


def test_families_have_per_partition_and_summed_lag():
    got = {f.name: f for f in le.families(SNAP)}
    lag = {tuple(s.labels.values()): s.value for s in got["kafka_consumergroup_lag"].samples}
    assert lag == {("alerts", "tx.scores", "0"): 10, ("alerts", "tx.scores", "1"): 0}
    total = got["kafka_consumergroup_lag_sum"].samples
    assert [(s.labels["group"], s.labels["topic"], s.value) for s in total] == [
        ("alerts", "tx.scores", 10)
    ]
    high = {s.labels["partition"]: s.value for s in got["kafka_topic_high_watermark"].samples}
    assert high == {"0": 100, "1": 50}


class Sampler:
    def __init__(self, fail=False):
        self.calls, self.fail = 0, fail

    def collect(self):
        self.calls += 1
        if self.fail:
            raise RuntimeError("broker down")
        return SNAP


def names(collector):
    return {f.name: f for f in collector.collect()}


def test_collector_samples_at_most_once_per_interval():
    t = [0.0]
    s = Sampler()
    c = le.LagCollector(s, 5.0, clock=lambda: t[0])
    names(c), names(c)
    assert s.calls == 1
    t[0] = 6.0
    names(c)
    assert s.calls == 2


def test_a_broker_outage_shows_as_up_0_and_no_stale_lag():
    c = le.LagCollector(Sampler(fail=True), 5.0, clock=lambda: 0.0)
    got = names(c)
    assert got["kafka_lag_exporter_up"].samples[0].value == 0.0
    assert got["kafka_consumergroup_lag"].samples == []


def test_the_exporter_imports_nothing_from_the_repository():
    import ast
    import inspect

    tree = ast.parse(inspect.getsource(le))
    roots = {
        (n.module or "").split(".")[0] if isinstance(n, ast.ImportFrom) else a.name.split(".")[0]
        for n in ast.walk(tree)
        for a in (n.names if isinstance(n, ast.Import | ast.ImportFrom) else [])
        if isinstance(n, ast.Import | ast.ImportFrom)
    }
    assert not roots & {"ops", "services", "stream", "features", "ml"}, roots
