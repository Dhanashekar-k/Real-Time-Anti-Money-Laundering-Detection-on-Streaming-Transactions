"""Pre-publication scan of the FULL git history (every ref): secrets, data files, big files, PII.

    uv run python -m tools.prepublication_scan            # -> results/M11/prepublication_scan.json

Read-only on the repository. It never rewrites history; if something real is found, a person
decides. Matches are REDACTED in the output (kind, file, commit and a masked prefix only).

What it looks at:
  * every blob reachable from any ref (`git rev-list --objects --all`): path, size, extension;
  * every line ADDED in any commit of any ref (`git log --all -p`) against secret patterns;
  * the same added lines for personal info: e-mail addresses, home-directory paths, the git
    author identities;
  * (optional) `detect-secrets` over the working tree, when it is available (`uvx`).
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from collections import Counter, defaultdict
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
BIG_BYTES = 5 * 1024 * 1024
# this scan's own output and source describe the patterns and quote what they matched (redacted);
# scanning them would only find the scan
SELF = {"results/M11/prepublication_scan.json", "tools/prepublication_scan.py"}
DATA_SUFFIXES = {
    ".csv", ".parquet", ".avro", ".orc", ".feather", ".arrow", ".pkl", ".pickle", ".npy", ".npz",
    ".h5", ".hdf5", ".db", ".sqlite", ".zip", ".gz", ".tgz", ".bz2", ".xz", ".7z", ".jar", ".bin",
    ".ubj", ".xgb", ".model", ".mp4", ".mov",
}  # fmt: skip
DATA_PREFIXES = ("data/", "warehouse/", "private/")

# kind -> pattern (compiled below). Deliberately broad; every hit is reviewed by a person.
SECRET_PATTERNS: dict[str, str] = {
    "anthropic_key": r"sk-ant-[A-Za-z0-9_\-]{10,}",
    "openai_style_key": r"\bsk-[A-Za-z0-9]{32,}\b",
    "aws_access_key_id": r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b",
    "aws_secret_assignment": r"(?i)aws_?secret(?:_access)?_?key\s*[=:]\s*['\"]?[A-Za-z0-9/+=]{30,}",
    "github_token": r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{30,}\b|github_pat_[A-Za-z0-9_]{40,}",
    "slack_token": r"\bxox[abprs]-[A-Za-z0-9-]{10,}",
    "private_key_block": r"-----BEGIN (?:RSA |EC |DSA |OPENSSH |PGP )?PRIVATE KEY-----",
    "google_api_key": r"\bAIza[0-9A-Za-z_\-]{35}\b",
    "kaggle_key": r"(?i)\"key\"\s*:\s*\"[0-9a-f]{32}\"",
    "password_assignment": r"(?i)\b(?:password|passwd|pwd)\s*[=:]\s*['\"]?(?!\s|\$|%|\{|<|None|null|true|false)[^\s'\"#,)]{4,}",  # noqa: E501
    "token_assignment": r"(?i)\b(?:api[_-]?key|secret|token)\s*[=:]\s*['\"][A-Za-z0-9_\-/+=]{20,}['\"]",  # noqa: E501
}
PII_PATTERNS: dict[str, str] = {
    "email_address": r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}",
    "home_directory_path": r"/Users/[A-Za-z0-9._\-]+/|/home/[A-Za-z0-9._\-]+/",
    "phone_number": r"(?<![\d.])\+?\d{1,2}[ .\-]?\(?\d{3}\)?[ .\-]\d{3}[ .\-]\d{4}(?![\d.])",
}
# an obvious placeholder is not a finding on its own; the lists are shown in the output
PLACEHOLDER = re.compile(
    r"(?i)(example|placeholder|changeme|change-me|your[_-]|xxxx|dummy|fake|redacted|test|"
    r"secret-?key-?here|<[^>]*>|\.\.\.)"
)
# ordinary text that matches the e-mail shape but is not an address
EMAIL_NOT_PII = re.compile(
    r"(?i)(noreply@|no-reply@|@example\.|@users\.noreply\.github\.com|@localhost|"
    r"@[0-9]+\.[0-9]+\.|@\d|@types/|@vitejs/|@tanstack/|@testing-library/|@babel/)"
)


# The reading of the hits above (Claude, 2026-12-05, from the hit lines; no secret value is kept).
TRIAGE = {
    "real_secrets_found": False,
    "password_assignment": "11 hits, all false positives: a SQL `PASSWORD :'svc_pw'` psql variable, "  # noqa: E501
    "`password = subprocess.run(...)`, `ADMIN_PW` / `AML_PG_PASSWORD` read from the environment with "  # noqa: E501
    "the compose file's local-dev default `postgres`. No credential beyond that local default.",
    "detect_secrets": "about 70 findings on tracked files: mostly hex strings (SHAs, hashes), 3 test fixture "  # noqa: E501
    "api-key strings (`k1`, `explicit`, a sentence), 1 helm `secret:` NAME reference, a base64 "
    "attack string in the injection test set (decodes to prose), a test path. No secret.",
    "env_file": ".env is gitignored and was never committed (git log --all -- .env is empty).",
    "big_or_data_files": "none over 5 MB; the 5 data-like blobs are small test fixtures and "
    "data/checksums.txt (checksums only). No IBM CSV rows, no parquet, nothing under data/ but that.",  # noqa: E501
    "personal_info": "an OWNER DECISION, not a leak: (1) every commit carries one author identity, "
    "name + a personal gmail address (see git_identities_in_history), public once pushed; "
    "(2) the home directory path (/Users/<account>/) appears in 11 files (results JSON from "
    "M02/M04/M10 and two manual/ pages); (3) one e-mail-shaped string in a unit-test fixture "
    "(`x@host`), not an address.",
}


def git(*args: str, text: bool = True) -> Any:
    out = subprocess.run(
        ["git", *args], cwd=ROOT, capture_output=True, check=True, text=text, errors="replace"
    )
    return out.stdout


def mask(s: str) -> str:
    s = s.strip()
    return s[:6] + "…" + f"({len(s)} chars)"


def blobs() -> list[dict[str, Any]]:
    """Every blob reachable from any ref: (sha, size, a path it appeared under)."""
    listing = git("rev-list", "--objects", "--all").splitlines()
    paths: dict[str, str] = {}
    for line in listing:
        sha, _, path = line.partition(" ")
        if path:
            paths.setdefault(sha, path)
    stdin = "\n".join(paths) + "\n"
    out = subprocess.run(
        ["git", "cat-file", "--batch-check=%(objectname) %(objecttype) %(objectsize)"],
        cwd=ROOT, input=stdin, capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    rows = []
    for line in out.splitlines():
        sha, kind, size = line.split()
        if kind == "blob":
            rows.append({"sha": sha, "path": paths[sha], "bytes": int(size)})
    return rows


def added_lines() -> Iterator[tuple[str, str, str]]:
    """(commit, path, added line) for every commit on every ref."""
    commit = path = ""
    proc = subprocess.Popen(
        ["git", "log", "--all", "-p", "--no-color", "--format=@@COMMIT %H", "-U0",
         "--diff-filter=AMR", "--no-ext-diff"],
        cwd=ROOT, stdout=subprocess.PIPE, text=True, errors="replace",
    )  # fmt: skip
    assert proc.stdout is not None
    for line in proc.stdout:
        if line.startswith("@@COMMIT "):
            commit = line.split()[1]
        elif line.startswith("+++ b/"):
            path = line[6:].rstrip("\n")
        elif line.startswith("+") and not line.startswith("+++") and path not in SELF:
            yield commit, path, line[1:].rstrip("\n")
    proc.wait()


def scan_text(
    patterns: dict[str, re.Pattern[str]],
) -> dict[str, list[dict[str, Any]]]:
    found: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen: set[tuple[str, str, str]] = set()
    for commit, path, line in added_lines():
        if len(line) > 4000:  # a minified blob or a data row; the size scan covers those
            continue
        for kind, rx in patterns.items():
            for m in rx.finditer(line):
                text = m.group(0)
                key = (kind, path, text)
                if key in seen:
                    continue
                seen.add(key)
                found[kind].append(
                    {
                        "path": path,
                        "commit": commit[:10],
                        "match": mask(text),
                        "context": line.strip()[:0],  # never keep the line itself
                        "placeholder_like": bool(PLACEHOLDER.search(line)),
                        "_raw": text,
                    }
                )
    return found


def authors() -> list[str]:
    seen: Counter[str] = Counter(git("log", "--all", "--format=%an <%ae>").splitlines())
    seen.update(git("log", "--all", "--format=%cn <%ce>").splitlines())
    return sorted(re.sub(r"<[^@>]*@", "<***@", a) for a in seen)  # the address itself is not kept


def detect_secrets_tree() -> dict[str, Any]:
    cmd = ["uvx", "--from", "detect-secrets", "detect-secrets", "scan",
           "--exclude-files", r"(^|/)(node_modules|\.venv|\.git|data|results|web/package-lock\.json|uv\.lock)(/|$)"]  # fmt: skip  # noqa: E501
    try:
        out = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=600)
        doc = json.loads(out.stdout)
    except Exception as e:  # noqa: BLE001 - optional tool
        return {"ran": False, "why": f"{type(e).__name__}: {e}"[:200]}
    hits = [
        {"path": p, "type": f["type"], "line": f["line_number"]}
        for p, fs in doc.get("results", {}).items()
        for f in fs
    ]
    return {"ran": True, "version": doc.get("version"), "scope": "git-tracked files only (never untracked/ignored ones such as .env), excludes "  # noqa: E501
            "node_modules/.venv/data/results/lockfiles", "findings": hits}  # fmt: skip


def main(argv: Sequence[str] | None = None) -> int:
    from batch.spark import common

    out_path = ROOT / "results" / "M11" / "prepublication_scan.json"
    refs = git("for-each-ref", "--format=%(refname:short)").split()
    n_commits = len(git("rev-list", "--all").split())

    all_blobs = blobs()
    big = [b for b in all_blobs if b["bytes"] > BIG_BYTES]
    data_like = [
        b for b in all_blobs
        if Path(b["path"]).suffix.lower() in DATA_SUFFIXES or b["path"].startswith(DATA_PREFIXES)
    ]  # fmt: skip
    secret_rx = {k: re.compile(v) for k, v in SECRET_PATTERNS.items()}
    pii_rx = {k: re.compile(v) for k, v in PII_PATTERNS.items()}
    secrets = scan_text(secret_rx)
    pii = scan_text(pii_rx)
    if "email_address" in pii:
        pii["email_address"] = [
            h for h in pii["email_address"] if not EMAIL_NOT_PII.search(h["_raw"])
        ]
    for group in (secrets, pii):
        for hits in group.values():
            for h in hits:
                h.pop("_raw", None)

    def summarize(group: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
        return {
            kind: {
                "count": len(hits),
                "not_placeholder_like": sum(1 for h in hits if not h["placeholder_like"]),
                "hits": hits,
            }
            for kind, hits in sorted(group.items())
        }

    doc = {
        "check": "pre-publication scan of the full git history (M11 step 1)",
        "refs_scanned": refs,
        "commits_scanned": n_commits,
        "blobs_scanned": len(all_blobs),
        "tools": {
            "own_regex": "tools/prepublication_scan.py (patterns in SECRET_PATTERNS, PII_PATTERNS)",
            "gitleaks": "not installed (needs brew/go; not installable without sudo here)",
            "detect_secrets_working_tree": detect_secrets_tree(),
        },
        "large_files_over_5mb": big,
        "data_like_files": [
            {k: b[k] for k in ("path", "bytes")} for b in sorted(data_like, key=lambda b: b["path"])
        ],
        "secret_findings": summarize(secrets),
        "personal_info_findings": summarize(pii),
        "git_identities_in_history": authors(),
        "triage": TRIAGE,
        **common.provenance(),
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    common.write_json(out_path, doc)
    real = sum(v["not_placeholder_like"] for v in doc["secret_findings"].values())
    print(f"{n_commits} commits, {len(all_blobs)} blobs, refs: {', '.join(refs)}")
    print(f"secret-pattern hits: { {k: v['count'] for k, v in doc['secret_findings'].items()} }")
    print(f"  of which not placeholder-like: {real}")
    print(f"PII hits: { {k: v['count'] for k, v in doc['personal_info_findings'].items()} }")
    print(f"blobs > 5 MB: {len(big)}; data-like files: {len(data_like)}")
    print(f"-> {out_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
