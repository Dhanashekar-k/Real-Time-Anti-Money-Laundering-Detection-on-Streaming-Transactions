"""The M06 batch runner against a FAKE Batch API: no key, no network, no money.

Pinned: the spend ceiling holds even though a submitted batch cannot be stopped (worst case is
reserved before submitting), a restart never submits or records anything twice, and an
interrupted submission stops the run instead of guessing.
"""

from __future__ import annotations

import json
from decimal import Decimal

import pytest

from eval import m06_eval_batch as batch
from services.agent import client

pytestmark = pytest.mark.unit

HAIKU, OPUS = "claude-haiku-5-5", "claude-opus-5-5"
PRICES = client.load_prices()


def item(group, i, model=HAIKU, chars=14_000):
    cfg = client.AgentConfig.default()
    params = client.build_request(
        model=model, system="S" * 5000, messages=[{"role": "user", "content": "U" * chars}], cfg=cfg
    )
    return batch.Item(f"{group}-{i}", group, params)


def message(output_tokens=400):
    return {
        "content": [{"type": "text", "text": "{}"}],
        "stop_reason": "end_turn",
        "model": "m",
        "usage": {
            "input_tokens": 9000, "output_tokens": output_tokens, "cache_read_input_tokens": 0,
            "cache_creation_input_tokens": 3000, "cache_creation": None,
        },
    }  # fmt: skip


class FakeApi:
    """Batches end after `polls` status checks; results come back in reverse order."""

    def __init__(self, polls=1, output_tokens=400, result_type=None, explode_on_create=None):
        self.created: list[list[str]] = []
        self.polls, self.output_tokens = polls, output_tokens
        self.result_type = result_type or {}
        self.explode_on_create = explode_on_create
        self._checks: dict[str, int] = {}
        self._batches: dict[str, list[str]] = {}
        self.max_in_flight_worst = Decimal(0)

    def create(self, requests):
        if self.explode_on_create == len(self.created):
            raise ConnectionError("lost the connection while submitting")
        ids = [r["custom_id"] for r in requests]
        batch_id = f"b{len(self.created)}"
        self.created.append(ids)
        self._batches[batch_id] = ids
        return batch_id

    def ended(self, batch_id):
        self._checks[batch_id] = self._checks.get(batch_id, 0) + 1
        return self._checks[batch_id] >= self.polls

    def results(self, batch_id):
        for cid in reversed(self._batches[batch_id]):
            kind = self.result_type.get(cid, "succeeded")
            ok = kind == "succeeded"
            yield cid, kind, message(self.output_tokens) if ok else None, None if ok else "boom"


def run(api, items, tmp_path, max_usd="15"):
    return batch.run_items(
        api, items, PRICES, state_path=tmp_path / "state.json", calls_path=tmp_path / "calls.jsonl",
        max_usd=Decimal(max_usd), poll_s=0, sleep=lambda _: None, log=lambda *_: None,
    )  # fmt: skip


def rows(tmp_path):
    return batch.load_rows(tmp_path / "calls.jsonl")


def test_every_item_is_submitted_once_in_its_group_and_recorded_with_its_batch_cost(tmp_path):
    items = [item("a", i) for i in range(3)] + [item("b", i) for i in range(2)]
    api = FakeApi(polls=3)
    out = run(api, items, tmp_path)
    assert out.stopped is None
    assert sorted(map(len, api.created)) == [2, 3]
    got = {r["custom_id"]: r for r in rows(tmp_path)}
    assert set(got) == {i.custom_id for i in items}
    usage = batch.namespace(message()).usage
    assert Decimal(got["a-0"]["cost_usd"]) == PRICES.cost(HAIKU, usage, batch=True)
    assert got["a-0"]["mode"] == "batch" and got["a-0"]["batch_id"].startswith("b")


def test_a_rerun_submits_and_records_nothing_again(tmp_path):
    items = [item("a", i) for i in range(3)]
    run(FakeApi(), items, tmp_path)
    again = FakeApi()
    run(again, items, tmp_path)
    assert again.created == [] and len(rows(tmp_path)) == 3


def test_a_restart_collects_a_submitted_batch_instead_of_resubmitting_it(tmp_path):
    class Dies(FakeApi):
        def ended(self, batch_id):
            raise KeyboardInterrupt

    items = [item("a", i) for i in range(3)]
    first = Dies()
    with pytest.raises(KeyboardInterrupt):
        run(first, items, tmp_path)
    second = FakeApi()
    second._batches = first._batches
    run(second, items, tmp_path)
    assert second.created == [] and len(rows(tmp_path)) == 3


def test_an_interrupted_submission_stops_every_later_run(tmp_path):
    items = [item("a", 0)]
    with pytest.raises(ConnectionError):
        run(FakeApi(explode_on_create=0), items, tmp_path)
    again = FakeApi()
    with pytest.raises(batch.InterruptedSubmission):
        run(again, items, tmp_path)
    assert again.created == []


def test_the_ceiling_holds_by_reserving_each_groups_worst_case_before_submitting(tmp_path):
    items = [item("a", i, OPUS) for i in range(20)] + [item("b", i, OPUS) for i in range(20)]
    worst_group = sum(batch.worst_case_usd(PRICES, i.params) for i in items[:20])
    limit = worst_group * Decimal("1.4")  # never both at once; one after the other fits

    class Watch(FakeApi):
        def create(self, requests):
            done = {r["custom_id"] for r in rows(tmp_path)}
            open_ids = {c for ids in self.created for c in ids} - done
            assert not open_ids, "the second group must wait until the first has real costs"
            return super().create(requests)

    out = run(Watch(output_tokens=100), items, tmp_path, max_usd=str(limit))
    assert out.stopped is None and len(rows(tmp_path)) == 40
    assert sum(Decimal(r["cost_usd"]) for r in rows(tmp_path)) <= limit


def test_a_group_that_can_never_fit_is_not_submitted_and_the_run_says_why(tmp_path):
    api = FakeApi()
    out = run(api, [item("a", i, OPUS) for i in range(10)], tmp_path, max_usd="0.05")
    assert api.created == [] and "a" in out.stopped


def test_money_already_in_the_calls_file_counts_against_the_ceiling(tmp_path):
    (tmp_path / "calls.jsonl").write_text(
        json.dumps({"custom_id": "online-1", "cost_usd": "14.999"}) + "\n"
    )
    api = FakeApi()
    out = run(api, [item("a", 0)], tmp_path)
    assert api.created == [] and out.stopped


def test_errored_and_expired_requests_are_recorded_free_of_cost(tmp_path):
    api = FakeApi(result_type={"a-1": "errored", "a-2": "expired"})
    run(api, [item("a", i) for i in range(3)], tmp_path)
    got = {r["custom_id"]: r for r in rows(tmp_path)}
    assert got["a-1"]["result_type"] == "errored" and got["a-1"]["cost_usd"] == "0"
    assert got["a-2"]["message"] is None and got["a-0"]["message"] is not None


def test_the_worst_case_is_above_a_reply_that_uses_the_whole_output_cap():
    p = item("a", 0, OPUS, chars=15_000).params
    usage = batch.namespace(message(output_tokens=p["max_tokens"])).usage
    usage.input_tokens = int(15_000 / 1.45)
    assert batch.worst_case_usd(PRICES, p) > PRICES.cost(OPUS, usage, batch=True)


def test_custom_ids_fit_the_api_pattern_and_must_be_unique(tmp_path):
    with pytest.raises(ValueError):
        run(FakeApi(), [item("a", 0), item("a", 0)], tmp_path)
    with pytest.raises(ValueError):
        batch.Item("has space", "a", {})


def test_the_real_batch_api_never_retries_a_submission(monkeypatch):
    import anthropic

    made = []

    class Spy:
        def __init__(self, **kw):
            made.append(kw)

    monkeypatch.setattr(anthropic, "Anthropic", Spy)
    batch.AnthropicBatchApi("k")
    assert {"api_key": "k", "max_retries": 0} in made  # a retried create could bill twice
