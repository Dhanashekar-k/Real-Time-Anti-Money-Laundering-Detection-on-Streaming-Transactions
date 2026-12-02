"""Config files resolve for a checkout, an explicit directory, a Glue driver's working directory and
a Python worker that only has the code zip (M09 5b). Results can go to an s3:// URI."""

import json
import os
import subprocess
import sys
import zipfile
from pathlib import Path
from typing import Any

import pytest

from batch.spark import common
from features import config_path

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def _no_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(config_path.ENV_VAR, raising=False)


def test_a_checkout_resolves_next_to_the_code(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    code = tmp_path / "features"
    code.mkdir()
    (code / "spec.yaml").write_text("local")
    cwd = tmp_path / "elsewhere"
    cwd.mkdir()
    (cwd / "spec.yaml").write_text("cwd")
    monkeypatch.chdir(cwd)
    assert config_path.config_file("spec.yaml", code) == code / "spec.yaml"  # the checkout wins


def test_the_override_directory_wins(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    code = tmp_path / "features"
    code.mkdir()
    (code / "spec.yaml").write_text("local")
    other = tmp_path / "cfg"
    other.mkdir()
    (other / "spec.yaml").write_text("override")
    monkeypatch.setenv(config_path.ENV_VAR, str(other))
    assert config_path.config_file("spec.yaml", code).read_text() == "override"


def test_glue_driver_finds_extra_files_in_the_working_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The code is in a zip (nothing at default_dir), --extra-files put the file in the cwd."""
    archive = tmp_path / "aml_code.zip"
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("features/spec.yaml", "from the zip")
    workdir = tmp_path / "glue_cwd"
    workdir.mkdir()
    (workdir / "spec.yaml").write_text("from extra-files")
    monkeypatch.chdir(workdir)
    assert config_path.config_file("spec.yaml", archive / "features").read_text() == (
        "from extra-files"
    )


def test_a_worker_with_only_the_zip_extracts_the_file_from_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    archive = tmp_path / "aml_code.zip"
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("features/spec.yaml", "from the zip")
        z.writestr("connectors/banks/bank_a.yaml", "bank")
    empty = tmp_path / "worker_cwd"
    empty.mkdir()
    monkeypatch.chdir(empty)
    monkeypatch.setattr("tempfile.gettempdir", lambda: str(tmp_path / "tmp"))
    got = config_path.config_file("spec.yaml", archive / "features")
    assert got.read_text() == "from the zip" and archive not in got.parents
    bank = config_path.config_file("bank_a.yaml", archive / "connectors" / "banks")
    assert bank.read_text() == "bank"


def test_a_missing_file_is_reported_at_the_expected_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    missing = tmp_path / "features"
    assert config_path.config_file("nope.yaml", missing) == missing / "nope.yaml"


def test_the_repo_files_still_resolve_where_they_did() -> None:
    """Local runs are unchanged: the four files the Glue jobs ship are the committed ones."""
    from features import expand, money, spec

    assert spec.SPEC_PATH == ROOT / "features" / "spec.yaml"
    assert money.FX_PATH == ROOT / "features" / "fx_rates.yaml"
    assert expand.names_path(spec.load_spec()).parent == ROOT / "features"
    assert (ROOT / "connectors" / "banks" / "bank_a.yaml").is_file()


def test_modules_load_from_a_zip_with_an_empty_working_directory(tmp_path: Path) -> None:
    """The Glue shape end to end: only the code zip on sys.path, cwd without the data files.
    The zip holds the repo's own features/, so this fails if a module still reads `__file__`."""
    archive = tmp_path / "aml_code.zip"
    with zipfile.ZipFile(archive, "w") as z:
        for name in (
            "__init__.py",
            "config_path.py",
            "spec.py",
            "spec.yaml",
            "money.py",
            "fx_rates.yaml",
            "expand.py",
            "feature_names_v1.txt",
        ):
            z.write(ROOT / "features" / name, f"features/{name}")
    workdir = tmp_path / "cwd"
    workdir.mkdir()
    code = (
        "import features.money as m, features.expand as e, features.spec as s;"
        "spec = s.load_spec();"
        "print(m.load_fx() is not None, len(e.names_path(spec).read_text()) > 0)"
    )
    env = {**os.environ, "PYTHONPATH": str(archive), "TMPDIR": str(tmp_path / "tmp")}
    (tmp_path / "tmp").mkdir()
    out = subprocess.run(
        [sys.executable, "-c", code], cwd=workdir, env=env, capture_output=True, text=True
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.split() == ["True", "True"]


# --- results to S3 ---------------------------------------------------------------------------


class _FakeS3:
    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_object(self, **kwargs: Any) -> None:
        self.puts.append(kwargs)


def test_results_location_keeps_s3_uris_as_strings() -> None:
    assert common.results_location("s3://b/results/") == "s3://b/results"
    assert common.results_location("/tmp/r") == Path("/tmp/r")
    assert common.result_path("s3://b/results", "hi_small", "ingest.json") == (
        "s3://b/results/hi_small/ingest.json"
    )
    assert common.result_path(Path("/tmp/r"), "hi_small", "x.json") == Path(
        "/tmp/r/hi_small/x.json"
    )


def test_write_json_uploads_to_an_s3_uri(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = _FakeS3()
    monkeypatch.setattr(common, "_s3_client", lambda: fake)
    common.write_json("s3://bkt/results/hi_small/features.json", {"rows": 3})
    (put,) = fake.puts
    assert (put["Bucket"], put["Key"]) == ("bkt", "results/hi_small/features.json")
    assert json.loads(put["Body"]) == {"rows": 3}


def test_write_json_still_writes_local_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(common, "_s3_client", lambda: pytest.fail("no S3 for a local path"))
    common.write_json(common.result_path(tmp_path, "d", "x.json"), {"a": 1})
    assert json.loads((tmp_path / "d" / "x.json").read_text()) == {"a": 1}
