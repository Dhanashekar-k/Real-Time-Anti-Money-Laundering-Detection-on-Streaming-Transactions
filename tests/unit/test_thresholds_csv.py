"""The thresholds a cluster is seeded with (M14): every registered bank has one, and they are the
numbers of the file `make seed-thresholds` reads, byte for byte in the checksum."""

import csv
import hashlib
import json
from pathlib import Path

import pytest

from ops import thresholds_csv as tc
from stream import banks

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
FILES = ROOT / "infra" / "helm" / "postgres" / "files"
SOURCE = ROOT / "results" / "M10" / "hi_small" / "thresholds_owners3.json"


def test_the_default_seed_has_a_threshold_for_every_registered_bank() -> None:
    import yaml

    default = yaml.safe_load((ROOT / "infra/helm/postgres/values.yaml").read_text())["seed"]["file"]
    rows = list(csv.DictReader((FILES / default).read_text().splitlines()))
    assert sorted(r["bank_id"] for r in rows) == sorted(banks.load().banks), (
        "a bank without a threshold raises no alert: seed one (ops/thresholds_csv.py)"
    )
    assert {r["model_version"] for r in rows} == {"3"}  # the serving champion (swap guard)


def test_the_owners3_csv_is_the_threshold_file_unrounded_and_its_checksum_holds() -> None:
    doc = json.loads(SOURCE.read_text())
    want = tc.csv_text(
        doc, version="m10-owners3", mode="budget", active_from="2026-12-06 03:46:38.24169+00"
    )
    assert (FILES / "bank_thresholds_owners3.csv").read_text() == want
    for row in csv.DictReader(want.splitlines()):
        assert float(row["threshold"]) == doc["banks"][row["bank_id"]]["budget"]["threshold"]
    line = (FILES / "bank_thresholds_owners3.csv.sha256").read_text().split()
    assert line == [hashlib.sha256(want.encode()).hexdigest(), "bank_thresholds_owners3.csv"]


def test_the_session_a_csv_is_untouched() -> None:
    text = (FILES / "bank_thresholds.csv").read_text()
    line = (FILES / "bank_thresholds.csv.sha256").read_text().split()
    assert line[0] == hashlib.sha256(text.encode()).hexdigest()
    assert [r["bank_id"] for r in csv.DictReader(text.splitlines())] == ["A", "B"]
