"""Who may read ground truth (D70, M07 step 2).

`ml.data` refuses `split == "test"`, and two older tests scan for that string. A reader that picks
rows by DATE, or does `SELECT *` on the raw table, never writes it. So this file lists, by name,
every source file that mentions the label, the raw table (whose columns include the label), the
training-set table (which holds labels) or the M07 access gate. A new one fails here until a person
adds it with a reason, in a diff that can be read.

These are text scans. They catch an ordinary new reader, not a name assembled at run time; the gate
in `eval/holdout_gate.py` and the owner's review of its diffs are the other two layers.
"""

from pathlib import Path

import pytest

from eval import holdout_gate

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
FOLDERS = ("ml", "batch", "features", "services", "ops", "eval", "airflow", "stream")

# may name the label column
LABEL = {
    "batch/spark/csv_to_iceberg.py": "writes the lake",
    "batch/spark/patterns.py": "M01 pattern table",
    "batch/spark/split.py": "M01 split report",
    "batch/spark/eda.py": "M01 EDA",
    "batch/spark/features.py": "docstring: the label is NOT read",
    "ml/data.py": "train/val labels; refuses the test split without the M02 flag",
    "ml/rules_baseline.py": "M02 rules, scored on train/val",
    "ml/drift_baseline.py": "lists it as a forbidden column",
    "eval/pattern_gap.py": "M02, train and val only",
    "eval/m06_case_truth.py": "M06 eval truth, logged",
    "eval/m06_feasibility.py": "M06 feasibility, logged",
    "eval/m06_fp_neighbourhood.py": "M06, validation only",
    "eval/holdout_gate.py": "the M07 gate",
    "stream/replayer/columns.py": "docstring: never selected",
}

# may name the raw table (SELECT * on it returns the label)
RAW_TABLE = {
    "batch/spark/csv_to_iceberg.py",
    "batch/spark/eda.py",
    "batch/spark/features.py",
    "batch/spark/money_check.py",
    "batch/spark/patterns.py",
    "batch/spark/split.py",
    "eval/m03_risk_checks.py",
    "eval/m04_state_size.py",
    "eval/m05_feed.py",
    "eval/m05_offline_volume.py",
    "eval/m06_case_truth.py",
    "eval/m06_feasibility.py",
    "eval/m06_fp_neighbourhood.py",
    "eval/m06_populate_cases.py",
    "eval/m06_smoke_coverage.py",
    "eval/memory_gate.py",
    "eval/oracle_timing.py",
    "eval/pattern_gap.py",
    "eval/holdout_gate.py",
    "ml/data.py",
    "services/agent/evidence.py",  # column whitelist, tested in tests/unit/test_evidence.py
    "stream/connectors/bench.py",
    "stream/replayer/columns.py",
    "stream/replayer/replayer.py",
}


def sources(root: Path = ROOT, folders: tuple[str, ...] = FOLDERS) -> list[Path]:
    return sorted(p for f in folders for p in (root / f).rglob("*.py"))


def mentioning(needle: str, root: Path = ROOT, folders: tuple[str, ...] = FOLDERS) -> set[str]:
    return {str(p.relative_to(root)) for p in sources(root, folders) if needle in p.read_text()}


def test_the_scan_finds_a_planted_reader(tmp_path: Path) -> None:
    (tmp_path / "airflow" / "dags").mkdir(parents=True)
    (tmp_path / "airflow" / "dags" / "sneaky.py").write_text(
        "q = 'SELECT * FROM raw_transactions WHERE event_ts_ms > 0'\n"
    )
    assert mentioning("raw_transactions", tmp_path) == {"airflow/dags/sneaky.py"}


def test_only_listed_files_name_the_label() -> None:
    assert mentioning("is_laundering") - set(LABEL) == set()


def test_only_listed_files_name_the_raw_table() -> None:
    assert mentioning("raw_transactions") - RAW_TABLE == set()


def test_only_the_builder_and_the_retrain_step_name_the_training_table() -> None:
    allowed = {"batch/spark/build_training_set.py", "ml/retrain.py", "eval/holdout_gate.py"}
    assert mentioning("training_examples") - allowed == set()


def test_only_the_registered_readers_use_the_gate() -> None:
    users = mentioning("holdout_gate") - {"eval/holdout_gate.py"}
    registered = {name.replace(".", "/") + ".py" for name in holdout_gate.READERS}
    assert users - registered == set()


def test_an_access_object_is_only_made_inside_the_gate() -> None:
    assert mentioning("Access(") - {"eval/holdout_gate.py"} == set()
