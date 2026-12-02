"""The batch jobs take their runtime, catalog, warehouse and namespace as parameters, with the old
local behaviour as the default. Text-level checks only: nothing here starts Spark, and nothing here
shows that the Glue settings work on AWS."""

import subprocess
import sys
from pathlib import Path

import pytest

from batch.spark import common, glue_entry

pytestmark = pytest.mark.unit


def test_default_catalog_is_the_local_jdbc_one(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in ("AML_CATALOG", "AML_WAREHOUSE"):
        monkeypatch.delenv(var, raising=False)
    confs = common.catalog_confs()
    assert confs["spark.sql.catalog.lake.catalog-impl"] == "org.apache.iceberg.jdbc.JdbcCatalog"
    assert confs["spark.sql.catalog.lake.warehouse"] == f"file://{common.WAREHOUSE}"
    assert confs["spark.sql.catalog.lake.uri"] == f"jdbc:postgresql://{common.PG}"
    assert "spark.sql.extensions" in confs


def test_glue_catalog_uses_the_glue_catalog_and_s3(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AML_CATALOG", raising=False)
    confs = common.catalog_confs("glue", "s3://bucket/warehouse")
    assert confs["spark.sql.catalog.lake.catalog-impl"] == "org.apache.iceberg.aws.glue.GlueCatalog"
    assert confs["spark.sql.catalog.lake.io-impl"] == "org.apache.iceberg.aws.s3.S3FileIO"
    assert confs["spark.sql.catalog.lake.warehouse"] == "s3://bucket/warehouse"
    assert not any("jdbc" in key for key in confs)


def test_environment_picks_catalog_and_warehouse_and_arguments_win(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("AML_CATALOG", "glue")
    monkeypatch.setenv("AML_WAREHOUSE", "s3://from-env/w")
    assert common.catalog_confs()["spark.sql.catalog.lake.warehouse"] == "s3://from-env/w"
    assert "GlueCatalog" in common.catalog_confs()["spark.sql.catalog.lake.catalog-impl"]
    explicit = common.catalog_confs("jdbc", "file:///x")
    assert explicit["spark.sql.catalog.lake.warehouse"] == "file:///x"
    assert "JdbcCatalog" in explicit["spark.sql.catalog.lake.catalog-impl"]


def test_unknown_catalog_or_runtime_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="catalog must be one of"):
        common.catalog_confs("hive")
    monkeypatch.setenv("AML_RUNTIME", "emr")
    with pytest.raises(ValueError, match="AML_RUNTIME"):
        common.runtime()


@pytest.mark.parametrize(
    ("path", "remote"),
    [
        ("s3://b/k.csv", True),
        ("s3a://b/k.csv", True),
        ("file:///a/b.csv", False),
        ("/a/b.csv", False),
    ],
)
def test_is_remote(path: str, remote: bool) -> None:
    assert common.is_remote(path) is remote


def test_glue_runtime_does_not_need_the_ssd(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(common, "DATA_ROOT", Path("/Volumes/definitely_not_mounted"))
    monkeypatch.setenv("AML_RUNTIME", "local")
    with pytest.raises(common.DataRootMissing):
        common.require_data_root()
    monkeypatch.setenv("AML_RUNTIME", "glue")
    assert common.require_data_root() == Path("/Volumes/definitely_not_mounted")


def test_remote_source_needs_spark_for_its_line_count() -> None:
    from batch.spark import csv_to_iceberg

    with pytest.raises(ValueError, match="remote"):
        csv_to_iceberg._file_facts("s3://bucket/HI-Large_Trans.csv")


def test_local_source_facts_are_unchanged(tmp_path: Path) -> None:
    from batch.spark import csv_to_iceberg

    csv = tmp_path / "t.csv"
    csv.write_bytes(b"h\na\nb\n")
    facts = csv_to_iceberg._file_facts(csv)
    assert facts["lines_minus_header"] == 2
    assert facts["size_bytes"] == 6
    assert csv_to_iceberg._file_facts(f"file://{csv}")["lines_minus_header"] == 2


def test_provenance_outside_a_checkout_is_never_clean(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(common, "ROOT", tmp_path)  # no .git here
    monkeypatch.setenv("AML_GIT_SHA", "a" * 40)
    doc = common.provenance()
    assert doc["git_sha"] == "a" * 40
    assert doc["git_dirty"] is None  # the provenance gate wants False, so this never passes it
    monkeypatch.delenv("AML_GIT_SHA")
    assert common.provenance()["git_sha"] == "unknown"


def test_entrypoint_sets_the_runtime_and_passes_job_arguments_on(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: dict[str, object] = {}

    class FakeJob:
        @staticmethod
        def main(argv: list[str]) -> None:
            seen["argv"] = argv

    # setenv first, so the teardown restores whatever the entrypoint writes into os.environ
    monkeypatch.setenv("AML_CATALOG", "jdbc")
    monkeypatch.setenv("AML_RUNTIME", "local")
    monkeypatch.delenv("AML_CATALOG")  # the entrypoint only defaults it when unset
    monkeypatch.setattr(glue_entry.importlib, "import_module", lambda name: FakeJob)
    glue_entry.main(
        ["--JOB_NAME", "j", "--job", "features", "--ds", "hi_large", "--namespace", "aml_x"]
    )
    assert seen["argv"] == ["--ds", "hi_large", "--namespace", "aml_x"]
    import os

    assert os.environ["AML_RUNTIME"] == "glue"
    assert os.environ["AML_CATALOG"] == "glue"


@pytest.mark.parametrize("module", ["csv_to_iceberg", "features"])
def test_jobs_accept_the_new_parameters(module: str) -> None:
    out = subprocess.run(
        [sys.executable, "-m", f"batch.spark.{module}", "--help"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    for flag in ("--namespace", "--warehouse", "--catalog", "--results-dir"):
        assert flag in out
