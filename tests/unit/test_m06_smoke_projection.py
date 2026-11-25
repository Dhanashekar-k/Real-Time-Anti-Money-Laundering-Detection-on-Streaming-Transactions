"""The arithmetic of the smoke-cost projection (M06): a projection, not a measurement."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from eval import m06_smoke_projection as proj
from services.agent import client

pytestmark = pytest.mark.unit


def usage(inp, out, read=0, write=0):
    return SimpleNamespace(
        input_tokens=inp, output_tokens=out, cache_read_input_tokens=read,
        cache_creation_input_tokens=write, cache_creation=None,
    )  # fmt: skip


def test_cached_calls_pay_one_cache_write_and_then_reads():
    p = client.load_prices()
    got = proj.projected_cost(
        p, "claude-haiku-5-5", system_tokens=1000, user_tokens=2000, output_tokens=500,
        n_calls=5, cached=True,
    )  # fmt: skip
    want = p.cost("claude-haiku-5-5", usage(2000, 500, write=1000)) + 4 * p.cost(
        "claude-haiku-5-5", usage(2000, 500, read=1000)
    )
    assert got == want


def test_uncached_calls_pay_the_whole_prompt_as_input_every_time():
    p = client.load_prices()
    got = proj.projected_cost(
        p, "claude-sonnet-5-5", system_tokens=1000, user_tokens=2000, output_tokens=500,
        n_calls=3, cached=False,
    )  # fmt: skip
    assert got == 3 * p.cost("claude-sonnet-5-5", usage(3000, 500))


def test_the_batch_rate_is_half():
    p = client.load_prices()
    kw = dict(system_tokens=1000, user_tokens=2000, output_tokens=500, n_calls=5, cached=False)
    assert (
        proj.projected_cost(p, "claude-opus-5-5", batch=True, **kw)
        == proj.projected_cost(p, "claude-opus-5-5", **kw) / 2
    )


def test_tokens_from_chars_uses_the_stated_ratio_and_rounds_up():
    assert proj.tokens_from_chars(1000, 4.0) == 250
    assert proj.tokens_from_chars(1001, 4.0) == 251
