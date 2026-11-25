"""services/common/provenance.py: a model is served only if its recorded runs are clean (D51).

D51 item 1: the claim "reproducible from the SHA" must be enforced by code, not by the worktree
procedure of D46. The gate reads `train.json` and `features.json`, refuses a dirty run, and refuses
when `features/ batch/ ml/` changed after the recorded SHA unless the commit is on a reviewed
accepted list (a commit that cannot change a fit, such as the D50 registry alias).

These tests use a real throwaway git repository, so what they show is git's behaviour, not a mock's.
"""

import json
import subprocess
from pathlib import Path

import pytest
import yaml

from services.common import provenance

pytestmark = pytest.mark.unit


def git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@t", *args],
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def commit(repo: Path, rel: str, text: str) -> str:
    p = repo / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)
    git(repo, "add", rel)
    git(repo, "commit", "-m", f"change {rel}")
    return git(repo, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    r = tmp_path / "repo"
    r.mkdir()
    git(r, "init", "-q", "-b", "main")
    commit(r, "ml/train.py", "v1\n")
    commit(r, "features/spec.yaml", "spec\n")
    commit(r, "batch/spark/job.py", "job\n")
    return r


def write_results(
    repo: Path,
    sha: str,
    *,
    train_dirty: bool = False,
    features_dirty: bool = False,
    features_sha: str | None = None,
    version: str = "3",
) -> Path:
    d = repo / "results" / "M02" / "hi_small"
    d.mkdir(parents=True, exist_ok=True)
    (d / "train.json").write_text(
        json.dumps(
            {
                "git_sha": sha,
                "git_dirty": train_dirty,
                "selection": {"model_version": version, "mlflow_run_id": "run-3"},
            }
        )
    )
    (d / "features.json").write_text(
        json.dumps({"git_sha": features_sha or sha, "git_dirty": features_dirty})
    )
    return d


def write_thresholds(repo: Path, version: str = "3") -> Path:
    p = repo / "config" / "thresholds_hi_small.yaml"
    p.parent.mkdir(exist_ok=True)
    p.write_text(yaml.safe_dump({"meta": {"dataset": "hi_small", "model_version": version}}))
    return p


def accepted_file(repo: Path, entries: list[dict[str, str]] | None = None) -> Path:
    p = repo / "config" / "provenance_accepted.yaml"
    p.parent.mkdir(exist_ok=True)
    p.write_text(yaml.safe_dump({"accepted": entries or []}))
    return p


def run(repo: Path, version: str = "3") -> dict:
    return provenance.check_provenance(
        "hi_small",
        version=version,
        repo=repo,
        results_dir=repo / "results" / "M02" / "hi_small",
        thresholds_file=repo / "config" / "thresholds_hi_small.yaml",
        accepted_file=repo / "config" / "provenance_accepted.yaml",
    )


def test_a_clean_run_at_head_passes_and_returns_an_attestation(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha)
    write_thresholds(repo)
    accepted_file(repo)
    att = run(repo)
    assert att["model_version"] == "3"
    assert att["train_git_sha"] == sha
    assert att["accepted_commits_used"] == []


def test_a_dirty_training_run_is_refused(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha, train_dirty=True)
    write_thresholds(repo)
    accepted_file(repo)
    with pytest.raises(provenance.ProvenanceError, match=r"train\.json.*git_dirty"):
        run(repo)


def test_a_dirty_feature_run_is_refused(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha, features_dirty=True)
    write_thresholds(repo)
    accepted_file(repo)
    with pytest.raises(provenance.ProvenanceError, match=r"features\.json.*git_dirty"):
        run(repo)


def test_a_missing_results_file_is_refused(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    d = write_results(repo, sha)
    (d / "train.json").unlink()
    write_thresholds(repo)
    accepted_file(repo)
    with pytest.raises(provenance.ProvenanceError, match=r"train\.json"):
        run(repo)


def test_a_change_to_ml_code_after_the_training_sha_is_refused(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha)
    write_thresholds(repo)
    accepted_file(repo)
    changed = commit(repo, "ml/train.py", "v2 changes the fit\n")
    with pytest.raises(provenance.ProvenanceError, match=changed[:10]):
        run(repo)


def test_a_change_outside_the_watched_paths_is_fine(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha)
    write_thresholds(repo)
    accepted_file(repo)
    commit(repo, "services/scorer/main.py", "scorer\n")
    commit(repo, "docs/decisions.md", "text\n")
    assert run(repo)["model_version"] == "3"


def test_a_reviewed_commit_on_the_accepted_list_passes_and_is_reported(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha)
    write_thresholds(repo)
    changed = commit(repo, "ml/registry.py", "aliases\n")
    accepted_file(repo, [{"sha": changed, "reason": "D50: alias helper, no fit code"}])
    att = run(repo)
    assert [a["sha"] for a in att["accepted_commits_used"]] == [changed]


def test_an_abbreviated_sha_on_the_accepted_list_does_not_match(repo: Path) -> None:
    """Only the full 40-character SHA counts, so a short prefix cannot admit another commit."""
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha)
    write_thresholds(repo)
    changed = commit(repo, "ml/registry.py", "aliases\n")
    accepted_file(repo, [{"sha": changed[:8], "reason": "short"}])
    with pytest.raises(provenance.ProvenanceError):
        run(repo)


def test_a_feature_run_is_checked_against_features_and_batch_only(repo: Path) -> None:
    """features.json is older than train.json: ml/ changes since then do not affect the table."""
    old = git(repo, "rev-parse", "HEAD")
    commit(repo, "ml/train.py", "v2\n")
    new = git(repo, "rev-parse", "HEAD")
    write_results(repo, new, features_sha=old)
    write_thresholds(repo)
    accepted_file(repo)
    assert run(repo)["feature_git_sha"] == old

    changed = commit(repo, "batch/spark/job.py", "job v2\n")
    write_results(repo, changed, features_sha=old)  # train.json is newer, features.json is not
    with pytest.raises(provenance.ProvenanceError, match=changed[:10]):
        run(repo)


def test_uncommitted_changes_to_watched_code_are_refused(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha)
    write_thresholds(repo)
    accepted_file(repo)
    (repo / "ml" / "train.py").write_text("edited, not committed\n")
    with pytest.raises(provenance.ProvenanceError, match="uncommitted"):
        run(repo)


def test_the_version_must_match_train_json_and_the_thresholds_file(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha, version="3")
    write_thresholds(repo, version="3")
    accepted_file(repo)
    with pytest.raises(provenance.ProvenanceError, match="version 5"):
        run(repo, version="5")
    write_thresholds(repo, version="4")
    with pytest.raises(provenance.ProvenanceError, match="thresholds_hi_small"):
        run(repo, version="3")


def test_every_problem_is_listed_not_just_the_first(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha, train_dirty=True, features_dirty=True)
    write_thresholds(repo)
    accepted_file(repo)
    with pytest.raises(provenance.ProvenanceError) as exc:
        run(repo)
    assert "train.json" in str(exc.value) and "features.json" in str(exc.value)


def test_the_real_repo_accepted_file_names_only_full_shas_with_a_reason() -> None:
    root = Path(__file__).resolve().parents[2]
    doc = yaml.safe_load((root / "config" / "provenance_accepted.yaml").read_text())
    for e in doc["accepted"]:
        assert len(e["sha"]) == 40 and e["reason"].strip()


def test_load_verified_champion_runs_the_gate_before_loading_anything() -> None:
    """D51 item 1: a real CALL of the gate (not a comment) precedes the model load."""
    import ast

    root = Path(__file__).resolve().parents[2]
    tree = ast.parse((root / "eval" / "model_eval.py").read_text())
    fn = next(
        n for n in ast.walk(tree)
        if isinstance(n, ast.FunctionDef) and n.name == "load_verified_champion"
    )  # fmt: skip
    calls = sorted((n.lineno, ast.unparse(n.func)) for n in ast.walk(fn) if isinstance(n, ast.Call))
    names = [name for _, name in calls]
    assert "check_provenance" in names and "mlflow.xgboost.load_model" in names
    assert names.index("check_provenance") < names.index("mlflow.xgboost.load_model")


def test_a_training_sha_that_is_not_an_ancestor_of_head_is_refused(repo: Path) -> None:
    """Review finding: `git log sha..HEAD` cannot see changes on another branch."""
    base = git(repo, "rev-parse", "HEAD")
    git(repo, "checkout", "-q", "-b", "side")
    side = commit(repo, "ml/train.py", "changed on a branch HEAD does not contain\n")
    git(repo, "checkout", "-q", "main")
    write_results(repo, side)
    write_thresholds(repo)
    accepted_file(repo)
    assert base != side
    with pytest.raises(provenance.ProvenanceError, match="not an ancestor"):
        run(repo)


def test_an_accepted_commit_applies_only_to_the_records_it_names(repo: Path) -> None:
    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha)
    write_thresholds(repo)
    changed = commit(repo, "batch/spark/common.py", "helper\n")
    accepted_file(repo, [{"sha": changed, "reason": "features only", "applies_to": ["features"]}])
    with pytest.raises(provenance.ProvenanceError, match=changed[:10]):
        run(repo)  # train.json also watches batch/, and the entry is for features.json only


def test_the_attestation_names_the_run_and_a_different_run_is_refused(tmp_path: Path) -> None:
    att = tmp_path / "a.json"
    att.write_text(json.dumps({"versions": [{"model_version": "3", "run_id": "abc"}]}))
    provenance.check_run(att, "3", "abc")
    with pytest.raises(provenance.ProvenanceError, match="run"):
        provenance.check_run(att, "3", "other")  # a rebuilt registry where "3" is another model
    with pytest.raises(provenance.ProvenanceError, match="not attested"):
        provenance.check_run(att, "4", "abc")


def test_the_registry_must_point_at_the_run_train_json_recorded(
    repo: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Review finding: attesting the registry's own run id proves nothing about the fit."""
    import mlflow

    sha = git(repo, "rev-parse", "HEAD")
    write_results(repo, sha)
    write_thresholds(repo)
    accepted_file(repo)

    class FakeClient:
        run_id = "run-3"

        def get_model_version(self, name: str, version: str):
            return type("MV", (), {"run_id": FakeClient.run_id})()

    monkeypatch.setattr(mlflow, "set_tracking_uri", lambda uri: None)
    monkeypatch.setattr(mlflow, "MlflowClient", FakeClient)
    kw = dict(
        repo=repo,
        results_dir=repo / "results" / "M02" / "hi_small",
        thresholds_file=repo / "config" / "thresholds_hi_small.yaml",
        accepted_file=repo / "config" / "provenance_accepted.yaml",
    )
    assert provenance.attest("hi_small", "3", "uri", **kw)["run_id"] == "run-3"
    FakeClient.run_id = "a-rebuilt-registry-run"
    with pytest.raises(provenance.ProvenanceError, match="train.json recorded run run-3"):
        provenance.attest("hi_small", "3", "uri", **kw)
