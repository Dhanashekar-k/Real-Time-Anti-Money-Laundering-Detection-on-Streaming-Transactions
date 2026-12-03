"""`aws login` profiles need awscrt on this machine (D84). Nothing here calls AWS: a throw-away
config file names a login profile, the login token cache is an empty temp directory and the
instance metadata service is off, so every lookup ends in "no cached login session", which proves
the credential provider loaded (the missing-awscrt failure is a different exception, raised before
the cache is read)."""

import asyncio
import re
import subprocess
from pathlib import Path

import pytest

from ops import aws_crt
from ops import cloud_scale as cs

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.unit

LOGIN_CONFIG = (
    "[profile fake-login]\n"
    "login_session = arn:aws:iam::000000000000:user/nobody\n"
    "region = us-east-2\n"
)
POD_CONFIG = "[profile pod]\nregion = us-east-2\n"


@pytest.fixture
def isolated_aws(tmp_path, monkeypatch):
    """Point botocore at temp files only: never ~/.aws, never the network."""
    for name in ("AWS_PROFILE", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    cache = tmp_path / "login-cache"
    cache.mkdir()
    (tmp_path / "boto.cfg").write_text("")
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "no-credentials"))
    monkeypatch.setenv("AWS_LOGIN_CACHE_DIRECTORY", str(cache))
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("BOTO_CONFIG", str(tmp_path / "boto.cfg"))

    def write(text: str) -> None:
        (tmp_path / "config").write_text(text)
        monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "config"))

    write(LOGIN_CONFIG)
    return write


def _no_crt(monkeypatch) -> None:
    from botocore import credentials

    monkeypatch.setattr(credentials, "EC", None)


def _missing_dependency(exc: Exception) -> bool:
    from botocore.exceptions import MissingDependencyException

    return isinstance(exc, MissingDependencyException)


# --- the guard -------------------------------------------------------------------------------


def test_awscrt_is_installed_here() -> None:
    """The regression catch: a lock or sync that lost the `cloud` group fails this first."""
    assert aws_crt.crt_problem() is None
    assert aws_crt.main() == 0


def test_the_guard_names_the_fix_when_awscrt_cannot_be_imported(monkeypatch, capsys) -> None:
    monkeypatch.setitem(__import__("sys").modules, "awscrt", None)  # `import awscrt` -> ImportError
    problem = aws_crt.crt_problem()
    assert problem and "awscrt cannot be imported" in problem and "uv sync" in problem
    assert aws_crt.main() == 2
    assert "uv sync" in capsys.readouterr().err


def test_the_guard_catches_a_botocore_that_found_no_crypto(monkeypatch) -> None:
    _no_crt(monkeypatch)
    assert "no usable crypto" in (aws_crt.crt_problem() or "")


def test_preflight_stops_before_any_aws_call_without_awscrt(monkeypatch, capsys) -> None:
    monkeypatch.setattr(aws_crt, "crt_problem", lambda: "awscrt cannot be imported (x): uv sync")

    def boom(*a, **k):
        raise AssertionError("an AWS call was made")

    monkeypatch.setattr(cs, "_aws", boom)
    assert cs.preflight("min12") == 2
    assert "uv sync" in capsys.readouterr().err


# --- the Makefile ------------------------------------------------------------------------------


def _make_n(*args: str) -> str:
    out = subprocess.run(
        ["make", "-n", *args], cwd=ROOT, capture_output=True, text=True, check=True
    )
    return out.stdout


@pytest.mark.parametrize(
    ("target", "first_aws_step"),
    [
        ("cloud-preflight", "ops.cloud_scale preflight"),
        ("cloud-up", "ops.cloud_scale preflight"),
        ("cloud-replayer-readcheck", "ops.cloud_scale banner readcheck"),
    ],
)
def test_session_start_targets_check_awscrt_first(target: str, first_aws_step: str) -> None:
    recipe = _make_n(target, "PROFILE=none")
    assert "ops.aws_crt" in recipe
    assert recipe.index("ops.aws_crt") < recipe.index(first_aws_step)


@pytest.mark.parametrize("target", ["cloud-down", "teardown-check"])
def test_a_teardown_is_never_blocked_by_the_awscrt_check(target: str) -> None:
    assert "ops.aws_crt" not in _make_n(target)


# --- every Python path that talks to AWS with the laptop's profile ---


def test_botocore_resolves_a_login_profile_with_awscrt(isolated_aws) -> None:
    import botocore.session

    session = botocore.session.Session(profile="fake-login")
    with pytest.raises(Exception) as caught:
        session.get_credentials()
    assert not _missing_dependency(caught.value), caught.value


def test_the_same_lookup_fails_loudly_without_awscrt(isolated_aws, monkeypatch) -> None:
    """The test above is not vacuous: without awscrt it takes the other branch."""
    import botocore.session
    from botocore.exceptions import MissingDependencyException

    _no_crt(monkeypatch)
    with pytest.raises(MissingDependencyException, match=r"botocore\[crt\]"):
        botocore.session.Session(profile="fake-login").get_credentials()


def test_boto3_session_pyiceberg_glue_resolves_a_login_profile(isolated_aws) -> None:
    """pyiceberg's Glue catalog builds boto3.Session(profile_name=glue.profile-name)."""
    import boto3

    with pytest.raises(Exception) as caught:
        boto3.Session(profile_name="fake-login", region_name="us-east-2").client("glue")
    assert not _missing_dependency(caught.value), caught.value


def test_pyiceberg_glue_catalog_with_the_catalog_settings_resolves_a_login_profile(
    isolated_aws,
) -> None:
    from pyiceberg.catalog import load_catalog

    from stream.replayer import catalog as cat

    props = cat.catalog_properties(
        cat.settings_from("glue", env={"AWS_PROFILE": "fake-login", "AWS_REGION": "us-east-2"}),
        default_uri=lambda: "",
        default_warehouse=lambda: "",
    )
    with pytest.raises(Exception) as caught:
        load_catalog(cat.CATALOG_NAME, **props)
    assert not _missing_dependency(caught.value), caught.value


def test_s3fs_aiobotocore_resolves_a_login_profile(isolated_aws) -> None:
    """The file reads of the readcheck go through fsspec/s3fs, which is aiobotocore."""
    from aiobotocore.session import AioSession

    async def lookup() -> None:
        await AioSession(profile="fake-login").get_credentials()

    with pytest.raises(Exception) as caught:
        asyncio.run(lookup())
    assert not _missing_dependency(caught.value), caught.value


def test_a_pod_profile_never_reaches_the_awscrt_branch(isolated_aws, monkeypatch) -> None:
    """EKS Pod Identity: no login_session in the profile, so the login provider steps aside even
    without awscrt and the container credentials provider answers (nothing to install in a pod)."""
    from botocore.credentials import LoginProvider

    isolated_aws(POD_CONFIG)
    _no_crt(monkeypatch)
    provider = LoginProvider(
        load_config=lambda: {"profiles": {"pod": {"region": "us-east-2"}}},
        client_creator=None,
        profile_name="pod",
    )
    assert provider.load() is None


def test_model_publish_reaches_mlflow_over_http_not_through_an_s3_client(monkeypatch) -> None:
    """The cluster's MLflow serves artifacts (`--serve-artifacts`); the publish tool's artifact
    repository for the run's URI is the HTTP proxy, so it needs no S3 client and no awscrt."""
    import mlflow
    from mlflow.store.artifact.artifact_repository_registry import get_artifact_repository

    mlflow.set_tracking_uri("http://127.0.0.1:9")
    repo = get_artifact_repository("mlflow-artifacts:/1/abc/artifacts")
    assert type(repo).__name__ == "MlflowArtifactsRepository"
    assert "s3://" not in (ROOT / "ops" / "model_publish.py").read_text()


# --- the images ----------------------------------------------------------------------------------


def test_awscrt_is_a_laptop_group_that_no_image_installs() -> None:
    import tomllib

    doc = tomllib.loads((ROOT / "pyproject.toml").read_text())
    assert doc["dependency-groups"]["cloud"] == ["botocore[crt]"]
    assert "cloud" in doc["tool"]["uv"]["default-groups"]  # `uv sync` and `uv run` install it
    for dockerfile in sorted((ROOT / "infra").rglob("Dockerfile*")):
        text = dockerfile.read_text()
        for line in re.findall(r"uv sync(?:[^\n]*\\\n)*[^\n]*", text):
            assert "--only-group" in line, f"{dockerfile}: installs every default group"
            assert "cloud" not in line, f"{dockerfile}: installs the laptop-only group"
        assert "awscrt" not in text and "botocore[crt]" not in text, dockerfile


def test_the_lock_pins_awscrt() -> None:
    assert re.search(r'^name = "awscrt"$', (ROOT / "uv.lock").read_text(), re.M)
