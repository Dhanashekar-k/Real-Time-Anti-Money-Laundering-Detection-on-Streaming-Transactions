"""`contracts/score.avsc` gained `scorer_recv_ts_ms` (P2-B01.2): optional, so BACKWARD compatible.

BACKWARD means a reader on the NEW schema can read a record written with the OLD one. `tx.scores`
has no registered subject in the registry (`make register-schemas` only handles
`tx.canonical-value`), so the check is fastavro's reader/writer resolution, as in
`test_avro_compat.py`, not the registry's endpoint. The OLD schema is the shipped one without the
field, and, where the `v1-final` tag is available, the schema exactly as v1 shipped it.
"""

import copy
import io
import json
import subprocess
from pathlib import Path
from typing import Any

import fastavro
import pytest
from fastavro.utils import generate_one

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
NEW = json.loads((ROOT / "contracts" / "score.avsc").read_text())
FIELD = "scorer_recv_ts_ms"


def old_without_field() -> dict[str, Any]:
    old = copy.deepcopy(NEW)
    old["fields"] = [f for f in old["fields"] if f["name"] != FIELD]
    assert len(old["fields"]) == len(NEW["fields"]) - 1
    return old


def v1_final_schema() -> dict[str, Any]:
    out = subprocess.run(
        ["git", "show", "v1-final:contracts/score.avsc"],
        cwd=ROOT, capture_output=True, text=True, check=False,
    )  # fmt: skip
    if out.returncode != 0:
        pytest.skip("tag v1-final not available")
    return json.loads(out.stdout)


def write(schema: dict[str, Any], record: dict[str, Any]) -> bytes:
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, fastavro.parse_schema(schema), record)
    return buf.getvalue()


def read(data: bytes, writer: dict[str, Any], reader: dict[str, Any]) -> dict[str, Any]:
    return fastavro.schemaless_reader(
        io.BytesIO(data), fastavro.parse_schema(writer), fastavro.parse_schema(reader)
    )


def test_the_new_field_is_optional_with_a_null_default() -> None:
    (field,) = [f for f in NEW["fields"] if f["name"] == FIELD]
    assert field["type"] == ["null", "long"]
    assert field["default"] is None


@pytest.mark.parametrize("old_schema", ["without_field", "v1_final"])
def test_a_new_schema_reader_decodes_an_old_schema_score_record(old_schema: str) -> None:
    old = old_without_field() if old_schema == "without_field" else v1_final_schema()
    assert FIELD not in {f["name"] for f in old["fields"]}
    record = generate_one(fastavro.parse_schema(old))
    got = read(write(old, record), old, NEW)
    assert got[FIELD] is None  # the default fills the field the old writer did not know
    assert {k: v for k, v in got.items() if k != FIELD} == record


def test_an_old_reader_still_decodes_a_new_record() -> None:
    """Not required by BACKWARD, but the scorer is upgraded before the alert service reads it."""
    old = old_without_field()
    record = generate_one(fastavro.parse_schema(NEW))
    record[FIELD] = 1_700_000_000_123
    got = read(write(NEW, record), NEW, old)
    assert FIELD not in got


def test_the_new_field_round_trips_a_value() -> None:
    record = generate_one(fastavro.parse_schema(NEW))
    record[FIELD] = 1_700_000_000_123
    assert read(write(NEW, record), NEW, NEW)[FIELD] == 1_700_000_000_123


def test_a_required_field_would_not_be_compatible() -> None:
    """The check can fail: the same field without a default is refused."""
    bad = copy.deepcopy(NEW)
    for f in bad["fields"]:
        if f["name"] == FIELD:
            f["type"] = "long"
            f.pop("default", None)
    old = old_without_field()
    record = generate_one(fastavro.parse_schema(old))
    with pytest.raises(fastavro.read.SchemaResolutionError):
        read(write(old, record), old, bad)
