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

# why ops/cloud_glue.py is listed below (the M09 Athena validation query counts rows and positives)
OPS_ATHENA = (
    "ops-only Athena validation count over the batch lakehouse; "
    "not in the Kafka/feature/serving path"
)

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
    "eval/m10_study.py": "M10 study truth table; service role only, aml_api has no grant",
    "stream/replayer/columns.py": "docstring: never selected",
    "ops/cloud_glue.py": OPS_ATHENA,
    "ops/sagemaker_job.py": "M12: the ONE Athena read of the HI-Large labels, after scoring",
    "eval/m12_cross_eval.py": "M12: joins HI-Large labels to scores; no feature path",
}

# may name the raw table (SELECT * on it returns the label)
RAW_TABLE = {
    "ops/cloud_glue.py",  # OPS_ATHENA
    "ops/sagemaker_job.py",  # M12: the one Athena read of the HI-Large labels, after scoring
    "eval/m12_cross_eval.py",  # M12: the evaluation says where its labels come from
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
    "eval/m09_source_counts.py",  # counts the CSV's label column (ingest check); docstring only
    "eval/m09_spot_check.py",  # explicit feature-input columns, never the label (unit-tested)
    "eval/memory_gate.py",
    "eval/oracle_timing.py",
    "eval/pattern_gap.py",
    "eval/holdout_gate.py",
    "ml/data.py",
    "services/agent/evidence.py",  # column whitelist, tested in tests/unit/test_evidence.py
    "stream/connectors/bench.py",
    "stream/replayer/columns.py",
    "stream/replayer/replayer.py",
    "stream/replayer/catalog.py",  # opens the table by name only; every scan is replayer.py's
    "stream/replayer/readcheck.py",  # replays through replayer.py's scan: SELECTED_FIELDS only
}


# may name a pattern type: ground truth too (CLAUDE.md rule 2)
PATTERN_TYPE = {
    "batch/spark/eda.py",
    "batch/spark/patterns.py",
    "eval/holdout_gate.py",
    "eval/m06_case_truth.py",
    "eval/m06_eval_posthoc.py",
    "eval/m06_eval_score.py",
    "eval/m06_feasibility.py",
    "eval/m06_fp_neighbourhood.py",
    "eval/m06_injection.py",
    "eval/m06_smoke.py",
    "eval/m06_smoke_coverage.py",
    "eval/m06_tuning_report.py",
    "eval/model_eval.py",
    "eval/pattern_gap.py",
    "ml/data.py",
    "ml/drift_baseline.py",  # lists it as forbidden
    "eval/m10_study.py",  # M10 study truth (service role only) and the pattern spread of the pool
    "services/agent/models.py",  # the DRAFT's suggested pattern (agent output schema)
    "services/api/models.py",  # the DRAFT's suggested pattern, shown to the reviewer
    "services/api/store.py",  # reads the draft's pattern_type from the stored draft
    "services/agent/validator.py",
}

# may name the pattern table's files
PATTERN_TABLE = {
    "eval/holdout_gate.py",
    "eval/m06_case_truth.py",
    "eval/m06_feasibility.py",
    "eval/m06_fp_neighbourhood.py",
    "eval/m06_smoke_coverage.py",
    "eval/pattern_gap.py",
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


def test_the_scan_finds_a_reader_that_goes_through_another_module(tmp_path: Path) -> None:
    """The two ways round the first version of this list: borrow the retrain step's loader, or
    read the pattern files. Neither names the label, the raw table or the training table."""
    (tmp_path / "eval").mkdir()
    (tmp_path / "eval" / "borrow.py").write_text("from ml.retrain import load_build\n")
    (tmp_path / "eval" / "pat.py").write_text("q = 'aml_hi_small/patterns/data/x.parquet'\n")
    (tmp_path / "eval" / "spark.py").write_text("from batch.spark import build_training_set\n")
    assert mentioning("load_build", tmp_path) == {"eval/borrow.py"}
    assert mentioning("patterns/", tmp_path) == {"eval/pat.py"}
    assert mentioning("build_training_set", tmp_path) == {"eval/spark.py"}


def test_only_the_retrain_step_loads_a_stored_build() -> None:
    assert mentioning("load_build") - {"ml/retrain.py"} == set()


def test_only_listed_files_use_the_builder_module() -> None:
    """Its `table_name` is the other way to the stored labels."""
    allowed = {
        "batch/spark/build_training_set.py",
        "eval/holdout_gate.py",
        "ml/retrain.py",
        "ops/nightly.py",
    }
    assert mentioning("build_training_set") - allowed == set()


def test_only_listed_files_name_pattern_types_or_the_pattern_table() -> None:
    assert mentioning("pattern_type") - PATTERN_TYPE == set()
    assert mentioning("patterns/") - PATTERN_TABLE == set()


def test_only_the_registered_readers_use_the_gate() -> None:
    users = mentioning("holdout_gate") - {"eval/holdout_gate.py"}
    registered = {name.replace(".", "/") + ".py" for name in holdout_gate.READERS}
    assert users - registered == set()


def test_an_access_object_is_only_made_inside_the_gate() -> None:
    assert mentioning("Access(") - {"eval/holdout_gate.py"} == set()
