"""P2-B00 B00.5: the typology label (the draft's pattern_type) is hidden by default.

The key is `show_pattern_label` in config/agent.yaml, read by AgentConfig. A config that does not
name the key also means hidden. (The API and UI do not consume the key yet.)
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from services.agent.client import AgentConfig

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]


def test_typology_label_is_hidden_by_default():
    doc = yaml.safe_load((ROOT / "config" / "agent.yaml").read_text())
    assert doc["show_pattern_label"] is False  # the shipped config names the key and sets it off
    assert AgentConfig.default().show_pattern_label is False
    without_key = {k: v for k, v in doc.items() if k != "show_pattern_label"}
    assert AgentConfig.from_dict(without_key).show_pattern_label is False
