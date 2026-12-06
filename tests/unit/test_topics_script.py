"""`infra/compose/topics.sh` takes the banks' raw topics from `config/banks.yaml` and from nowhere
else (M14 part 2). It used to carry its own list: bank_c.raw was 3 there and 6 in the registry, and
`make topics` printed "ok" because the static row won. Run against a fake `rpk` (no broker, no
Docker)."""

import json
import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest

from stream import banks

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "infra" / "compose" / "topics.sh"
HOUR = 3_600_000
needs_jq = pytest.mark.skipif(shutil.which("jq") is None, reason="jq is not installed")

FAKE_RPK = """#!/usr/bin/env python3
import json, os, sys
state = json.load(open(os.environ["FAKE_RPK_STATE"]))
args = sys.argv[1:]
if args[:2] == ["topic", "list"]:
    print(json.dumps([{"name": n} for n in state]))
elif args[:2] == ["topic", "describe"]:
    p, r = state[args[2]]
    print(json.dumps([{"summary": {"partitions": p},
                       "configs": [{"key": "retention.ms", "value": str(r)}]}]))
else:  # create / add-partitions: remembered, never needed to answer
    open(os.environ["FAKE_RPK_STATE"] + ".calls", "a").write(" ".join(args) + "\\n")
"""


def live_matching_the_registry() -> dict[str, list[int]]:
    reg = banks.load()
    live = {t: [p, r] for t, p, r in reg.topic_rows()}
    live["tx.canonical"] = [reg.canonical_partitions(), 48 * HOUR]
    live["tx.dlq"] = [1, 7 * 24 * HOUR]
    live["tx.late"] = [1, 7 * 24 * HOUR]
    live["tx.features"] = [12, 24 * HOUR]
    live["tx.scores"] = [12, 48 * HOUR]
    return live


def run_script(tmp_path: Path, live: dict, script: Path = SCRIPT) -> subprocess.CompletedProcess:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    rpk = bin_dir / "rpk"
    rpk.write_text(FAKE_RPK)
    rpk.chmod(rpk.stat().st_mode | stat.S_IXUSR)
    state = tmp_path / "state.json"
    state.write_text(json.dumps(live))
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "FAKE_RPK_STATE": str(state),
    }
    env.pop("AML_TOPICS_SPEC", None)
    return subprocess.run(
        ["bash", str(script)], capture_output=True, text=True, env=env, cwd=ROOT, check=False
    )


def test_no_bank_raw_topic_is_in_the_static_list() -> None:
    src = SCRIPT.read_text()
    static = src[src.index("TOPICS=(") : src.index(")\n", src.index("TOPICS=("))]
    assert "bank_" not in static, "a bank's raw topic belongs in config/banks.yaml only"
    assert "tx.canonical" in static  # the shared topics stay here


@needs_jq
def test_a_live_layout_equal_to_the_registry_is_ok(tmp_path: Path) -> None:
    done = run_script(tmp_path, live_matching_the_registry())
    assert done.returncode == 0, done.stderr
    reg = banks.load()
    for topic, partitions, retention in reg.topic_rows():
        assert (
            f"ok       {topic} (partitions={partitions}, retention.ms={retention})" in done.stdout
        )


@needs_jq
def test_a_registry_that_disagrees_with_a_live_bank_topic_is_drift(tmp_path: Path) -> None:
    """The case that was silent: the live topic and the registry say different partition counts."""
    live = live_matching_the_registry()
    live["bank_c.raw"][0] = banks.load().banks["C"].raw_partitions + 3
    done = run_script(tmp_path, live)
    assert done.returncode == 1
    assert "DRIFT    bank_c.raw" in done.stderr


@needs_jq
def test_a_static_row_that_disagrees_with_the_registry_is_a_conflict(tmp_path: Path) -> None:
    """A bank row put back into a copy of the script with other numbers: it stops, it never wins."""
    root = tmp_path / "root"
    (root / "infra" / "compose").mkdir(parents=True)
    for entry in ROOT.iterdir():
        if entry.name not in ("infra", ".git"):
            (root / entry.name).symlink_to(entry)
    text = SCRIPT.read_text().replace(
        '  "tx.canonical ', '  "bank_c.raw     9   $((24 * HOUR))"\n  "tx.canonical ', 1
    )
    copy = root / "infra" / "compose" / "topics.sh"
    copy.write_text(text)
    done = run_script(tmp_path, live_matching_the_registry(), script=copy)
    assert done.returncode == 1 and "CONFLICT bank_c.raw" in done.stderr
