"""`make cloud-llm-secret`: the key reaches kubectl on stdin and nowhere else (M14, rule 6).

The key below is a made-up string; every test looks for it everywhere it must not be: arguments,
the child's environment, files, what is printed, an exception's text."""

import json
import re
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from ops import llm_secret as ls

pytestmark = pytest.mark.unit

KEY = "sk-test-0123456789-NOT-A-REAL-KEY"
ENV = {"AML_ANTHROPIC_API_KEY": KEY, "PATH": "/usr/bin", "AWS_PROFILE": "stream-aml"}


class FakeKubectl:
    """A stand-in for subprocess.run that records everything it is given."""

    def __init__(self, returncode: int = 0, stdout: str = "secret/anthropic-api-key", stderr=""):
        self.calls: list[dict] = []
        self.answer = SimpleNamespace(returncode=returncode, stdout=stdout, stderr=stderr)

    def __call__(self, argv, **kw):
        self.calls.append({"argv": list(argv), **kw})
        return self.answer


@pytest.fixture
def kubeconfig(tmp_path: Path) -> dict[str, Path]:
    path = tmp_path / "scale.config"
    path.write_text("apiVersion: v1\n")
    return {"eks": path}


def test_the_key_is_on_stdin_only(kubeconfig) -> None:
    run = FakeKubectl()
    ls.create_secret("eks", environ=ENV, run=run, kubeconfigs=kubeconfig)
    (call,) = run.calls
    assert not any(KEY in a for a in call["argv"])  # not an argument (`ps` shows arguments)
    assert KEY not in json.dumps(call["env"])  # not in kubectl's environment either
    assert "AML_ANTHROPIC_API_KEY" not in call["env"]
    assert "AWS_PROFILE" in call["env"]  # the rest of the environment is kept (kubectl's auth)
    manifest = json.loads(call["input"])
    assert manifest["kind"] == "Secret" and manifest["stringData"] == {"AML_ANTHROPIC_API_KEY": KEY}
    assert manifest["metadata"] | {"labels": None} == {
        "name": "anthropic-api-key",
        "namespace": "aml",
        "labels": None,
    }  # the name and key the apps chart mounts (agent.keySecret)


def test_kubectl_is_told_to_use_server_side_apply_so_no_copy_of_the_key_is_annotated(
    kubeconfig,
) -> None:
    """Client-side apply writes the whole object, key included, into an annotation."""
    run = FakeKubectl()
    ls.create_secret("eks", environ=ENV, run=run, kubeconfigs=kubeconfig)
    argv = run.calls[0]["argv"]
    assert argv[:2] == ["kubectl", "--kubeconfig"] and "apply" in argv
    assert "--server-side" in argv
    assert argv[argv.index("-f") + 1] == "-"  # the manifest is read from stdin, not a file


def test_nothing_that_is_printed_or_raised_holds_the_key(kubeconfig, capsys) -> None:
    # kubectl echoing the manifest back in an error is scrubbed before anyone sees it
    run = FakeKubectl(returncode=1, stdout="", stderr=f"error: invalid value {KEY} for field")
    with pytest.raises(ls.SecretError) as err:
        ls.create_secret("eks", environ=ENV, run=run, kubeconfigs=kubeconfig)
    assert KEY not in str(err.value) and "<key>" in str(err.value)
    ok = FakeKubectl(stdout=f"secret/{KEY}")
    answer = ls.create_secret("eks", environ=ENV, run=ok, kubeconfigs=kubeconfig)
    assert KEY not in answer
    out = capsys.readouterr()
    assert KEY not in out.out and KEY not in out.err


def test_the_main_function_prints_neither_the_key_nor_its_variable_value(
    kubeconfig, monkeypatch, capsys
) -> None:
    monkeypatch.setenv("AML_ANTHROPIC_API_KEY", KEY)
    monkeypatch.setattr(ls, "KUBECONFIGS", kubeconfig)
    monkeypatch.setattr(ls, "create_secret", lambda target, **kw: "secret/anthropic-api-key")
    assert ls.main(["--target", "eks"]) == 0
    seen = capsys.readouterr()
    assert KEY not in seen.out + seen.err and "applied to eks" in seen.out


def test_the_key_is_not_written_to_any_file(kubeconfig, tmp_path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    ls.create_secret("eks", environ=ENV, run=FakeKubectl(), kubeconfigs=kubeconfig)
    for f in tmp_path.rglob("*"):
        if f.is_file():
            assert KEY not in f.read_text(errors="ignore"), f


def test_the_module_never_writes_a_file_or_logs() -> None:
    """The source has no `open(`, `write`, `tempfile`, `logging` or `print` of the key."""
    src = Path(ls.__file__).read_text()
    code = "\n".join(line for line in src.splitlines() if not line.lstrip().startswith("#"))
    for banned in (
        "tempfile",
        "logging",
        ".write_text(",
        ".write_bytes(",
        "open(",
        "NamedTemporary",
    ):
        assert banned not in code, banned
    for line in code.splitlines():
        if "print(" in line:
            assert "{key" not in line and "(key" not in line, line  # the key is never interpolated


def test_a_missing_or_malformed_key_is_refused_without_echoing_it(kubeconfig) -> None:
    for env in ({}, {"AML_ANTHROPIC_API_KEY": ""}):
        with pytest.raises(ls.SecretError, match="not set"):
            ls.key_from_env(env)
    bad = "sk-test-with space"
    with pytest.raises(ls.SecretError) as err:
        ls.key_from_env({"AML_ANTHROPIC_API_KEY": bad})
    assert bad not in str(err.value)
    with pytest.raises(ls.SecretError):
        ls.key_from_env({"AML_ANTHROPIC_API_KEY": "sk-test\nsecond-line"})
    run = FakeKubectl()
    with pytest.raises(ls.SecretError):
        ls.create_secret("eks", environ={}, run=run, kubeconfigs=kubeconfig)
    assert run.calls == []  # nothing was sent


def test_it_refuses_when_there_is_no_cluster(tmp_path) -> None:
    run = FakeKubectl()
    with pytest.raises(ls.SecretError, match="does not exist"):
        ls.create_secret("eks", environ=ENV, run=run, kubeconfigs={"eks": tmp_path / "nope"})
    assert run.calls == []


def test_only_the_apps_own_variable_is_read() -> None:
    """CLAUDE.md rule 6: the variable of Claude Code's own billing is never touched. The secret's
    key and the variable read are the app's `AML_` one."""
    assert ls.VARIABLE == "AML_ANTHROPIC_API_KEY"
    src = Path(ls.__file__).read_text()
    for match in re.finditer(r"[A-Z_]*ANTHROPIC[A-Z_]*", src):
        assert match.group(0).startswith("AML_"), match.group(0)


def test_the_real_subprocess_gets_the_key_on_stdin_only(tmp_path) -> None:
    """With a stand-in `kubectl` (a script that records what it was given), not the fake runner."""
    fake = tmp_path / "bin"
    fake.mkdir()
    log = tmp_path / "seen.txt"
    script = fake / "kubectl"
    script.write_text(
        "#!/bin/sh\n"
        f'echo "ARGS: $*" > {log}\n'
        f"env | grep -c ANTHROPIC >> {log}\n"
        f"cat >> {log}\n"
        'echo "secret/anthropic-api-key"\n'
    )
    script.chmod(0o755)
    config = tmp_path / "scale.config"
    config.write_text("x")
    env = {"AML_ANTHROPIC_API_KEY": KEY, "PATH": f"{fake}:/usr/bin:/bin"}
    out = ls.create_secret("eks", environ=env, run=subprocess.run, kubeconfigs={"eks": config})
    assert out == "secret/anthropic-api-key"
    seen = log.read_text()
    assert KEY not in seen.splitlines()[0]  # the arguments line
    assert seen.splitlines()[1] == "0"  # no ANTHROPIC variable in kubectl's environment
    assert KEY in seen  # ... and the stdin it was given held the key
