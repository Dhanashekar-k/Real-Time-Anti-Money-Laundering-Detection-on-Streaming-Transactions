"""The throughput collector (M14): its slices, its lag arithmetic and its stop rule. No cluster."""

import pytest

from ops import throughput as tp

pytestmark = pytest.mark.unit


def test_every_rate_gets_its_own_day_and_its_own_number_of_messages():
    got = tp.plan_slices([3000, 6000, 10000], 90)
    assert [s["from"] for s in got] == ["2022-09-07", "2022-09-08", "2022-09-09"]
    assert [s["to"] for s in got] == ["2022-09-08", "2022-09-09", "2022-09-10"]
    assert [s["max_messages"] for s in got] == [270_000, 540_000, 900_000]
    assert len({s["from"] for s in got}) == 3  # fresh: no two rates replay the same day


def test_the_replayers_own_line_gives_messages_and_seconds():
    log = "x\nreplayed 120000 messages ({'A': 1, 'B': 2, 'C': 3}) in 40.7s -> /tmp/r.json\n"
    assert tp.parse_replayed(log) == (120000, 40.7)
    with pytest.raises(tp.ThroughputError):
        tp.parse_replayed("nothing here")


def test_the_slope_is_the_least_squares_line_and_needs_three_points():
    pts = [(0.0, 0.0), (15.0, 150.0), (30.0, 300.0), (45.0, 450.0)]
    assert tp.slope_per_second(pts) == pytest.approx(10.0)
    assert tp.slope_per_second(pts[:2]) is None
    assert tp.slope_per_second([(1.0, 1.0)] * 3) is None


def _lag(values, step=15.0, t0=1000.0):
    return [(t0 + i * step, float(v)) for i, v in enumerate(values)]


def test_a_flat_lag_does_not_grow_and_a_rising_one_does():
    flat = tp.judge(offered=3000, achieved=2950, lag=_lag([0, 900, 800, 950, 850, 900]),
                    lo=1000.0, hi=1075.0, growth_fraction=0.01)  # fmt: skip
    assert flat["lag_grows"] is False and flat["judged"] is True
    rising = tp.judge(offered=3000, achieved=2950, lag=_lag([0, 3000, 6500, 9800, 13000, 16500]),
                      lo=1000.0, hi=1075.0, growth_fraction=0.01)  # fmt: skip
    assert rising["lag_grows"] is True
    assert rising["lag_slope_per_s"] > 0.01 * 3000


def test_too_few_samples_is_not_judged_rather_than_called_flat():
    got = tp.judge(offered=500, achieved=500, lag=_lag([0, 10]), lo=1000.0, hi=1015.0,
                   growth_fraction=0.01)  # fmt: skip
    assert got["judged"] is False and got["lag_grows"] is None


def test_a_replayer_that_did_not_keep_up_is_flagged_not_blamed_on_the_pipeline():
    got = tp.judge(offered=10000, achieved=6000, lag=_lag([0, 0, 0, 0, 0]), lo=1000.0,
                   hi=1060.0, growth_fraction=0.01)  # fmt: skip
    assert got["replayer_limited"] is True and got["lag_grows"] is False


class FakeCluster(tp.Cluster):
    name = "fake"

    def __init__(self):
        self.rates = []

    def install_replay(self, run_id, sets):
        self.rates.append([s for s in sets if s.startswith("pacing.value")][0])
        return "job"

    def wait_job(self, job, timeout_s):
        pass

    def job_info(self, job):
        return {"start": 1000.0, "end": 1075.0}

    def job_log(self, job):
        return "replayed 270000 messages ({}) in 90.0s -> x"


def test_the_series_stops_at_the_first_rate_where_the_lag_grows(monkeypatch):
    rising = _lag([0, 3000, 6500, 9800, 13000, 16500, 20000, 23000, 26000])
    flat = _lag([0, 800, 900, 700, 900, 800, 850, 900, 800])
    seen = iter([flat, rising])  # the pending-records series of each rate
    monkeypatch.setattr(tp.time, "sleep", lambda s: None)
    monkeypatch.setattr(tp, "prom_range", lambda *a, **k: next(seen))
    monkeypatch.setattr(tp, "prom_range_by", lambda *a, **k: {"aml-features-r1": flat})
    fake = FakeCluster()
    doc = tp.run(fake, [3000, 6000, 10000], seconds=90, growth_fraction=0.01, settle_s=0,
                 budget_minutes=60)  # fmt: skip
    assert doc["rates_run"] == [3000, 6000]  # 10000 was never started
    assert fake.rates == ["pacing.value=3000", "pacing.value=6000"]
    assert doc["stopped_because"] == "the lag grew at 6000 msg/s"
    assert [r["lag_grows"] for r in doc["results"]] == [False, True]


def test_the_time_budget_stops_a_series_but_never_before_its_first_rate(monkeypatch):
    flat = _lag([0, 800, 900, 700, 900, 800, 850, 900, 800])
    monkeypatch.setattr(tp.time, "sleep", lambda s: None)
    monkeypatch.setattr(tp, "prom_range", lambda *a, **k: flat)
    monkeypatch.setattr(tp, "prom_range_by", lambda *a, **k: {"g": flat})
    doc = tp.run(FakeCluster(), [3000, 6000], seconds=90, growth_fraction=0.01, settle_s=0,
                 budget_minutes=0.0)  # fmt: skip
    assert doc["rates_run"] == [3000]
    assert doc["stopped_because"].startswith("time budget")
