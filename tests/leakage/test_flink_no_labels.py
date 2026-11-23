"""CLAUDE.md rule 2 for the M04 Flink job: no label, pattern or split name in its code or contracts.

The job reads `tx.canonical` (Avro, no label field: tests/leakage/test_schemas_no_labels.py) and
holds only the legs of those records. This test scans what is NOT covered elsewhere: the job's
own sources (comments removed, so a sentence about labels does not count), its feature-name list and
the spec's `forbidden_inputs`, so a later edit that makes the job read or carry a label by name
fails here.
"""

import re
from pathlib import Path

import pytest

from features.spec import load_spec

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
MODULE = ROOT / "stream" / "flink-features"
# "laundering", "pattern_type" and "attempt_id" match anywhere (camelCase isLaundering too); the
# plain words split / label / pattern only as whole words, so LegSplitter is not a hit.
_WORD = re.compile(
    r"laundering|pattern_?type|attempt_?id|(?<![a-z0-9])(?:split|label|pattern)(?![a-z0-9])",
    re.IGNORECASE,
)


def _strip_comments(java: str) -> str:
    java = re.sub(r"/\*.*?\*/", "", java, flags=re.DOTALL)
    return re.sub(r"//[^\n]*", "", java)


def _java_files(sub: str) -> list[Path]:
    files = sorted((MODULE / "src" / sub).rglob("*.java"))
    assert files, f"no Java sources under {MODULE / 'src' / sub}"
    return files


def test_the_spec_forbidden_inputs_are_the_names_this_scan_covers() -> None:
    spec = load_spec()
    for name in spec.forbidden_inputs:
        assert _WORD.search(name), f"{name!r} is forbidden by the spec but not matched by this scan"


@pytest.mark.parametrize("sub", ["main"])
def test_no_job_source_mentions_a_label_like_name(sub: str) -> None:
    hits = []
    for path in _java_files(sub):
        for number, line in enumerate(_strip_comments(path.read_text()).splitlines(), 1):
            if _WORD.search(line):
                hits.append(f"{path.relative_to(ROOT)}:{number}: {line.strip()}")
    assert hits == []


def test_no_feature_name_looks_like_a_label() -> None:
    names = (ROOT / "features" / "feature_names_v1.txt").read_text().split()
    assert [n for n in names if _WORD.search(n)] == []
