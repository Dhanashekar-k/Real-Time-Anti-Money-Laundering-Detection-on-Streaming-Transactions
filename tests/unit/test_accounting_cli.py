"""`python -m ops.accounting --run <id>`: reads a run's inputs, calls the owner's `conservation`,
writes `accounting.json` (P2-B01.8). The law inside `conservation` is the owner's and is tested in
`test_b01_owner_stubs.py`; this tests only the plumbing, with `conservation` replaced by a fake."""

import json
from pathlib import Path
from typing import Any

import pytest

from ops import accounting as acc

pytestmark = pytest.mark.unit

BOUNDARY = "tx.canonical->tx.features"


def write_inputs(directory: Path, run: str = "r1") -> Path:
    d = directory / run
    d.mkdir(parents=True)
    (d / acc.INPUTS).write_text(
        json.dumps(
            {
                "offsets": [[BOUNDARY, 0, 0, 10], [BOUNDARY, 1, 0, 4]],
                "consumed": [[BOUNDARY, 0, 10], [BOUNDARY, 1, 4]],
                "categories": [[BOUNDARY, 0, {"scored": 10}], [BOUNDARY, 1, {"scored": 3}]],
            }
        )
    )
    return d


def fake(offsets: Any, consumed: Any, categories: Any) -> list[acc.PartitionAccount]:
    out = []
    for (b, p), (lo, hi) in sorted(offsets.items()):
        counts = dict(categories[(b, p)])
        out.append(acc.PartitionAccount(b, p, hi - lo, counts, hi - lo - sum(counts.values())))
    return out


def test_the_inputs_become_the_three_mappings_conservation_takes(tmp_path: Path) -> None:
    d = write_inputs(tmp_path)
    offsets, consumed, categories = acc.load_inputs(d / acc.INPUTS)
    assert offsets == {(BOUNDARY, 0): (0, 10), (BOUNDARY, 1): (0, 4)}
    assert consumed == {(BOUNDARY, 0): 10, (BOUNDARY, 1): 4}
    assert categories[(BOUNDARY, 1)] == {"scored": 3}


def test_the_cli_writes_one_account_per_partition_and_says_which_residuals_are_not_zero(
    tmp_path: Path,
) -> None:
    d = write_inputs(tmp_path)
    doc = acc.run_accounting("r1", tmp_path, conservation=fake)
    assert [a["partition"] for a in doc["accounts"]] == [0, 1]
    assert doc["all_residual_zero"] is False
    assert doc["nonzero_residual"] == [{"boundary": BOUNDARY, "partition": 1, "residual": 1}]
    assert json.loads((d / "accounting.json").read_text())["accounts"] == doc["accounts"]
    assert doc["accounts"][0] == {
        "boundary": BOUNDARY, "partition": 0, "in": 10, "out": {"scored": 10}, "residual": 0,
    }  # fmt: skip


def test_all_zero_residuals_pass(tmp_path: Path) -> None:
    write_inputs(tmp_path)
    ok = lambda o, c, k: [acc.PartitionAccount(b, p, 1, {"scored": 1}, 0) for (b, p) in sorted(o)]  # noqa: E731
    assert acc.run_accounting("r1", tmp_path, conservation=ok)["all_residual_zero"] is True


def test_while_the_body_is_a_stub_the_cli_says_so_and_writes_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    d = write_inputs(tmp_path)
    assert acc.main(["--run", "r1", "--results-dir", str(tmp_path)]) == 3
    assert "owner" in capsys.readouterr().err
    assert not (d / "accounting.json").exists()


def test_a_run_without_inputs_is_an_error_not_an_empty_pass(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (tmp_path / "r1").mkdir()
    assert acc.main(["--run", "r1", "--results-dir", str(tmp_path)]) == 2
    assert acc.INPUTS in capsys.readouterr().err


def test_no_partition_at_all_is_not_a_pass(tmp_path: Path) -> None:
    d = tmp_path / "r1"
    d.mkdir()
    (d / acc.INPUTS).write_text(json.dumps({"offsets": [], "consumed": [], "categories": []}))
    with pytest.raises(ValueError, match="no partition"):
        acc.run_accounting("r1", tmp_path, conservation=lambda o, c, k: [])
