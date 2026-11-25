"""CLAUDE.md rule 2 for M05: no label, pattern or split name in the scorer, the alert service, or
what they write.

The scorer reads `tx.features` and writes `tx.scores` (both Avro, scanned by
test_schemas_no_labels.py). The alert service writes `alerts.feature_values`, keyed by feature
names. This scans what is NOT covered elsewhere: the services' own code (Python strings and names,
comments removed), the alert table's columns, the feature names an alert stores, and a real scored
batch (every key at any depth).
"""

import ast
import json
import re
from pathlib import Path

import pytest

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
_WORD = re.compile(
    r"laundering|pattern_?type|attempt_?id|(?<![a-z0-9])(?:split|label|pattern)(?![a-z0-9])",
    re.IGNORECASE,
)
SERVICES = ["scorer", "alerts", "common"]


def _code_without_comments_and_docstrings(path: Path) -> list[tuple[int, str]]:
    """(line, text) of every name and string literal that is not a docstring."""
    tree = ast.parse(path.read_text())
    docstrings = {
        id(n.body[0].value)
        for n in ast.walk(tree)
        if isinstance(n, ast.Module | ast.FunctionDef | ast.ClassDef | ast.AsyncFunctionDef)
        and n.body
        and isinstance(n.body[0], ast.Expr)
        and isinstance(n.body[0].value, ast.Constant)
    }
    out = []
    for n in ast.walk(tree):
        if isinstance(n, ast.Constant) and isinstance(n.value, str) and id(n) not in docstrings:
            out.append((n.lineno, n.value))
        elif isinstance(n, ast.Name):
            out.append((n.lineno, n.id))
        elif isinstance(n, ast.Attribute):
            if (
                n.attr != "split"
            ):  # `str.split` is a method, not data; a field named split is a Name
                out.append((n.lineno, n.attr))
        elif isinstance(n, ast.arg):
            out.append((n.lineno, n.arg))
    return out


def test_the_scan_can_fail():
    """Positive control on a throwaway file: a string, a name and an attribute are all seen."""
    import tempfile

    with tempfile.TemporaryDirectory() as d:
        f = Path(d) / "x.py"
        f.write_text(
            '"""doc about labels"""\nis_laundering = 1\nq = {"pattern_type": 2}\nr.split_x\n'
        )
        hits = [t for _, t in _code_without_comments_and_docstrings(f) if _WORD.search(t)]
    assert "is_laundering" in hits and "pattern_type" in hits
    assert not any("doc about labels" in h for h in hits)  # a docstring is not code


EXTRA_FILES = [
    "eval/m05_feed.py", "ops/realtime.py", "ops/pipeline.py", "ops/apps.py", "eval/m05_run.py",
]  # fmt: skip


@pytest.mark.parametrize("pkg", [*SERVICES, "extra"])
def test_no_service_code_mentions_a_label_like_name(pkg):
    hits = []
    files = (
        [ROOT / f for f in EXTRA_FILES]  # also publish to or read from Kafka
        if pkg == "extra"
        else sorted((ROOT / "services" / pkg).glob("*.py"))
    )
    assert files
    for path in files:
        for line, text in _code_without_comments_and_docstrings(path):
            if _WORD.search(text):
                hits.append(f"{path.relative_to(ROOT)}:{line}: {text[:60]}")
    assert hits == []


def test_the_alert_table_has_no_label_like_column():
    sql = (ROOT / "contracts" / "postgres_schema.sql").read_text()
    block = sql[sql.index("CREATE TABLE IF NOT EXISTS alerts") :].split(");", 1)[0]
    cols = re.findall(r"^\s{4}(\w+)\s", block, flags=re.M)
    assert "tx_id" in cols and "feature_values" in cols
    assert [c for c in cols if _WORD.search(c)] == []


def test_a_scored_batch_has_no_label_like_key_at_any_depth():
    import numpy as np
    import xgboost as xgb

    from services.scorer import core

    names = (ROOT / "features" / "feature_names_v1.txt").read_text().split()
    rng = np.random.default_rng(0)
    x = rng.normal(size=(100, len(names))).astype(np.float32)
    b = xgb.train(
        {"objective": "binary:logistic", "max_depth": 2},
        xgb.DMatrix(x, label=(x[:, 0] > 0).astype(int), feature_names=names),
        3,
    )
    bundle = core.ModelBundle(b, "aml-xgb", "3", 1, names, best_iteration=2)
    row = {
        "tx_id": 1, "bank_id": "A", "event_ts_ms": 1, "sender_key": "A:s", "receiver_key": "A:r",
        "amount_paid_usd_cents": 1, "spec_version": 1, "values": [float(v) for v in x[0]],
        "replay_emit_ts_ms": None, "connector_ts_ms": 1, "features_ts_ms": 2,
    }  # fmt: skip
    out = core.score_batch(bundle, [row], {"A": 0.0}, now_ms=3)
    keys: list[str] = []

    def walk(o):
        if isinstance(o, dict):
            for k, v in o.items():
                keys.append(str(k))
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)
        elif isinstance(o, str):
            keys.append(o)  # a feature name appears as a string value in top_contribs

    walk(json.loads(json.dumps(out)))
    assert out[0]["is_candidate"] and len(out[0]["top_contribs"]) == 5
    assert [k for k in keys if _WORD.search(k)] == []


# ---- services/agent (M06): labels never enter the evidence, the prompt or the draft ------------
#
# The agent's OUTPUT schema has a field called `pattern_type` (a typology the model asserts, not a
# ground-truth label), so the bare-word ban of the scorer and alert service cannot apply as it is.
# The exemption is exactly the names of the output contract's `pattern*` fields (and the
# identifiers spelled from `pattern_type`: PatternType, PATTERN_TYPES, check_pattern_type), cut out
# of the text before it is scanned. Everything else stays banned in code: is_laundering, split,
# label, attempt_id, `pattern` on its own and the `patterns` table (the eval's ground truth).
# The evidence query's column list has its own test with the evidence builder (M06 step 4).
_OUTPUT_FIELDS = json.loads((ROOT / "contracts" / "agent_output.schema.json").read_text())[
    "properties"
]
AGENT_EXEMPT_NAMES = sorted(k for k in _OUTPUT_FIELDS if "pattern" in k)
_AGENT_EXEMPT = re.compile(
    "|".join([*map(re.escape, AGENT_EXEMPT_NAMES), r"pattern_?types?"]), re.IGNORECASE
)
_AGENT_WORD = re.compile(
    r"laundering|attempt_?id|(?<![a-z0-9])(?:splits?|labels?|patterns?)(?![a-z0-9])",
    re.IGNORECASE,
)


def _agent_hit(text: str) -> bool:
    return bool(_AGENT_WORD.search(_AGENT_EXEMPT.sub(" ", text)))


def test_the_agent_exemption_is_only_the_output_contracts_pattern_fields():
    assert AGENT_EXEMPT_NAMES == ["pattern_rationale", "pattern_type"]


def test_the_agent_scan_can_fail_and_exempts_only_the_output_field_names():
    import tempfile

    with tempfile.TemporaryDirectory() as d:
        bad = Path(d) / "bad.py"
        bad.write_text(
            "is_laundering = 1\n"
            'q = "SELECT * FROM lake.aml_hi_small.patterns"\n'
            "f(split, attempt_id, pattern_label, pattern, labels)\n"
            'r = x.split(",")\n'  # a str.split method is not data
        )
        ok = Path(d) / "ok.py"
        ok.write_text(
            'PatternType = 1\nPATTERN_TYPES = ()\ndef check_pattern_type(): return "pattern_type"\n'
            'k = "pattern_rationale"\n'
        )
        bad_hits = {t for _, t in _code_without_comments_and_docstrings(bad) if _agent_hit(t)}
        ok_hits = [t for _, t in _code_without_comments_and_docstrings(ok) if _agent_hit(t)]
    assert {
        "is_laundering",
        "split",
        "attempt_id",
        "pattern_label",
        "pattern",
        "labels",
    } <= bad_hits
    assert any(t.endswith("patterns") for t in bad_hits)  # the table read
    assert "," not in bad_hits  # the method `split` and its argument are not flagged
    assert ok_hits == []


def test_no_agent_code_mentions_a_label_like_name():
    files = sorted((ROOT / "services" / "agent").rglob("*.py"))
    assert files
    hits = []
    for path in files:
        for line, text in _code_without_comments_and_docstrings(path):
            if _agent_hit(text):
                hits.append(f"{path.relative_to(ROOT)}:{line}: {text[:60]}")
    assert hits == []
