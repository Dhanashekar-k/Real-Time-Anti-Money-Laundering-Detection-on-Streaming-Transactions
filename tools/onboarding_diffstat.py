"""What onboarding Bank C changed: the files of its commit by class (config, results, code).

    uv run python -m tools.onboarding_diffstat [--commit 14dc419]
    # -> results/M10/onboarding_config_only.json

Reads `git show --stat --format= <commit>` and sorts every path into one of three classes:

* results: a file under `results/` (what the run wrote, not what changed the platform);
* config:  a YAML, JSON, TOML or INI file outside `results/` (the bank's mapping, the registry, the
           compose and Prometheus files that name its connector);
* code:    anything else, including a file whose type is not known (the safe side: a path this
           script does not recognise counts against "no code changes", never for it).

The "4 config files and 0 code changes" headline row reads the counts from the JSON. If a commit
does not give those numbers, the JSON says what it does give and the renderer prints that.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results" / "M10" / "onboarding_config_only.json"
COMMIT = "14dc419"
CONFIG_SUFFIXES = {".yaml", ".yml", ".json", ".toml", ".ini", ".cfg"}
CLASSES = ("config", "results", "code")
# `path | 12 ++--`, `path | Bin 0 -> 12 bytes`, `old => new` and `dir/{old => new}/file` renames
STAT_LINE = re.compile(r"^\s*(?P<path>\S.*?)\s+\|\s+(?:\d+|Bin)\b")


class StatError(Exception):
    """The stat output cannot be trusted (an abbreviated path)."""


def paths_from_stat(stat: str) -> list[str]:
    """The paths of a `git show --stat` output (the summary line has no `|`, so it is skipped)."""
    out = []
    for line in stat.splitlines():
        m = STAT_LINE.match(line)
        if not m:
            continue
        path = m["path"]
        if path.startswith("..."):
            raise StatError(f"abbreviated path in the stat output: {path!r}")
        if " => " in path:  # a rename: classify the new path
            path = re.sub(r"\{[^{}]* => ([^{}]*)\}", r"\1", path).replace("//", "/")
            if " => " in path:
                path = path.split(" => ")[-1]
        out.append(path)
    return out


def classify(path: str) -> str:
    if path.startswith("results/"):
        return "results"
    if Path(path).suffix.lower() in CONFIG_SUFFIXES:
        return "config"
    return "code"


def by_class(paths: Sequence[str]) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {c: [] for c in CLASSES}
    for p in paths:
        out[classify(p)].append(p)
    return out


def _git(*args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=ROOT, capture_output=True, text=True, check=True
    ).stdout


def record(commit: str = COMMIT, stat: str | None = None) -> dict[str, Any]:
    stat = stat if stat is not None else _git("show", "--stat=400", "--format=", commit)
    files = by_class(paths_from_stat(stat))
    full = _git("rev-parse", commit).strip()
    script = Path(__file__).resolve().relative_to(ROOT)
    return {
        "what": "files changed by the commit that onboarded Bank C, by class (D88, D98)",
        "commit": full,
        "commit_subject": _git("show", "-s", "--format=%s", commit).strip(),
        "command": f"git show --stat --format= {commit}",
        "classes": {
            "config": "a YAML, JSON, TOML or INI file outside results/",
            "results": "a file under results/",
            "code": "anything else, and any file type this script does not recognise",
        },
        "files": files,
        "config_files": len(files["config"]),
        "results_files": len(files["results"]),
        "code_files": len(files["code"]),
        "script": str(script),
        "script_blob_sha": _git("hash-object", str(script)).strip(),
        "git_sha": _git("rev-parse", "HEAD").strip(),
        "git_dirty": bool(_git("status", "--porcelain").strip()),
        "timestamp": datetime.now(UTC).isoformat(timespec="seconds"),
    }


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--commit", default=COMMIT)
    p.add_argument("--out", type=Path, default=OUT)
    args = p.parse_args(argv)
    try:
        doc = record(args.commit)
    except StatError as exc:
        print(f"not written: {exc}", file=sys.stderr)
        return 1
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(doc, indent=2) + "\n")
    print(
        f"{doc['config_files']} config, {doc['results_files']} results, "
        f"{doc['code_files']} code files in {doc['commit'][:7]} -> {args.out.relative_to(ROOT)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
