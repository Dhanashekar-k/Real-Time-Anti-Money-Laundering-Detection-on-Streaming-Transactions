"""`seed-thresholds FILE=` (M10, D88): a thresholds file for another bank split seeds new rows,
including a bank the platform did not serve before, and never reuses an old version name."""

import json
from contextlib import contextmanager
from pathlib import Path

import pytest

from services.common import thresholds as T

pytestmark = pytest.mark.unit


class Cur:
    rowcount = 1


class Conn:
    def __init__(self, log):
        self.log = log

    def execute(self, sql, params=None):
        self.log.append(params)
        return Cur()

    @contextmanager
    def transaction(self):
        yield


class Pool:
    def __init__(self):
        self.log = []

    @contextmanager
    def connection(self):
        yield Conn(self.log)


def doc(variant: str | None) -> dict:
    meta = {"dataset": "hi_small", "model_version": "3"}
    if variant:
        meta["variant"] = variant
    return {
        "meta": meta,
        "banks": {b: {"budget": {"threshold": 0.1 * (i + 1)}} for i, b in enumerate("ABC")},
    }


def test_a_json_file_seeds_every_bank_in_it_with_a_version_that_names_the_variant(
    tmp_path: Path,
) -> None:
    f = tmp_path / "t.json"
    f.write_text(json.dumps(doc("owners3")))
    pool = Pool()
    assert T.seed_from_yaml(pool, "hi_small", mode="budget", path=f) == 3
    assert [p[0] for p in pool.log] == ["A", "B", "C"]
    assert {p[1] for p in pool.log} == {"hi_small-v3-budget-owners3"}
    assert [p[3] for p in pool.log] == pytest.approx([0.1, 0.2, 0.3])


def test_without_a_variant_the_version_is_the_old_one_and_an_explicit_version_wins(
    tmp_path: Path,
) -> None:
    f = tmp_path / "t.json"
    f.write_text(json.dumps(doc(None)))
    assert T.default_version(doc(None), "budget") == "hi_small-v3-budget"
    pool = Pool()
    T.seed_from_yaml(pool, "hi_small", mode="budget", path=f, version="mine")
    assert {p[1] for p in pool.log} == {"mine"}


def test_the_default_still_reads_config_thresholds() -> None:
    pool = Pool()
    T.seed_from_yaml(pool, "hi_small", mode="f1_optimal")
    assert [p[0] for p in pool.log] == ["A", "B"]
