"""The services' environment settings (services/common/settings.py)."""

import importlib

import pytest

from services.common import settings


@pytest.fixture
def reload_settings(monkeypatch):
    yield lambda: importlib.reload(settings)
    monkeypatch.undo()
    importlib.reload(settings)


def test_metrics_listen_on_loopback_unless_the_environment_says_otherwise(
    monkeypatch, reload_settings
):
    monkeypatch.delenv("AML_METRICS_ADDR", raising=False)
    assert reload_settings().METRICS_ADDR == "127.0.0.1"
    monkeypatch.setenv("AML_METRICS_ADDR", "0.0.0.0")
    assert reload_settings().METRICS_ADDR == "0.0.0.0"  # noqa: S104 - what a Pod sets
