"""D68: only a person accepts a commit onto `config/provenance_accepted.yaml`.

A tripwire, not proof. It fails when a commit after the baseline changes the list and carries a
Claude co-author trailer. A commit made by Claude without the trailer would pass, so the rule
itself (CLAUDE.md rule 4) is the control and this only catches slips. The two commits before the
baseline that touched the list do carry the trailer (D68 says what happens to their entries).
"""

import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
ACCEPTED = "config/provenance_accepted.yaml"
BASELINE = "1b14379"  # HEAD when the rule was made


def claude_coauthored(repo: Path, since: str, path: str) -> list[str]:
    """Commits in `since..HEAD` that touch `path` and name Claude as a co-author."""
    out = subprocess.run(
        ["git", "log", "--format=%H%x1f%B%x1e", f"{since}..HEAD", "--", path],
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    found = []
    for record in out.split("\x1e"):
        if not record.strip():
            continue
        sha, _, message = record.strip().partition("\x1f")
        lines = [line.strip().lower() for line in message.splitlines()]
        if any(
            line.startswith("co-authored-by:") and ("claude" in line or "anthropic" in line)
            for line in lines
        ):
            found.append(sha)
    return found


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
        cwd=repo,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _commit(repo: Path, path: str, text: str, message: str) -> str:
    (repo / path).parent.mkdir(parents=True, exist_ok=True)
    (repo / path).write_text(text)
    _git(repo, "add", path)
    _git(repo, "commit", "-q", "--no-gpg-sign", "-m", message)
    return _git(repo, "rev-parse", "HEAD")


def test_the_tripwire_fires_on_a_claude_coauthored_change(tmp_path: Path) -> None:
    """Positive and negative controls on a throwaway repository."""
    _git(tmp_path, "init", "-q")
    base = _commit(tmp_path, "README", "x\n", "base")
    _commit(tmp_path, ACCEPTED, "accepted: []\n", "chore: accept, by a person")
    _commit(tmp_path, "ml/x.py", "1\n", "feat: x\n\nCo-Authored-By: Claude <noreply@anthropic.com>")
    assert claude_coauthored(tmp_path, base, ACCEPTED) == []  # other files do not count
    bad = _commit(
        tmp_path,
        ACCEPTED,
        "accepted: [1]\n",
        "chore: accept\n\nco-authored-by: Claude Sonnet <noreply@anthropic.com>",
    )
    assert claude_coauthored(tmp_path, base, ACCEPTED) == [bad]


def test_no_claude_coauthored_commit_changed_the_accepted_list() -> None:
    known = subprocess.run(
        ["git", "cat-file", "-e", f"{BASELINE}^{{commit}}"], cwd=ROOT, capture_output=True
    )
    if known.returncode:
        pytest.skip(f"baseline {BASELINE} is not in this clone (shallow checkout)")
    assert claude_coauthored(ROOT, BASELINE, ACCEPTED) == []
