"""The provenance gate for a served model (D51 item 1, D59).

"Reproducible from the SHA" has to be enforced by code. A model version may be served only if:
  * `train.json` and `features.json` of its dataset exist and record `git_dirty: false`;
  * no commit touched `features/ batch/ ml/` after the SHA in `train.json`, and none touched
    `features/ batch/` after the SHA in `features.json`, unless the commit's full SHA is on the
    reviewed list `config/provenance_accepted.yaml` (a commit that cannot change a fit);
  * the working tree has no uncommitted change under those paths;
  * the version equals the one `train.json` and the thresholds file were written for.

It needs git, so it runs on the host (`make apps`, `make seed-thresholds`, the evaluation) and
writes an attestation; the scorer container has no git and refuses any version the attestation
does not name.
Every problem is collected and reported together, so one run shows everything that is wrong.
"""

import json
import subprocess
from pathlib import Path
from typing import Any

import yaml

from services.common import settings

ROOT = Path(__file__).resolve().parents[2]
MODEL_PATHS = ("features", "batch", "ml")
FEATURE_PATHS = ("features", "batch")
ACCEPTED_FILE = ROOT / "config" / "provenance_accepted.yaml"


class ProvenanceError(RuntimeError):
    """The model version is not provably reproducible from its recorded run."""


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ["git", *args], cwd=repo, capture_output=True, text=True, check=True
    ).stdout.strip()


def _load(path: Path, problems: list[str]) -> dict[str, Any] | None:
    if not path.is_file():
        problems.append(f"{path.name} is missing ({path})")
        return None
    return json.loads(path.read_text())


def _run_record(doc: dict[str, Any] | None, name: str, problems: list[str]) -> str | None:
    """The recorded SHA of a clean run, or None after adding what is wrong."""
    if doc is None:
        return None
    if doc.get("git_dirty") is not False:
        problems.append(f"{name}: git_dirty is {doc.get('git_dirty')!r}, a clean run is required")
    sha = doc.get("git_sha")
    if not isinstance(sha, str) or len(sha) != 40:
        problems.append(f"{name}: no full git_sha recorded")
        return None
    return sha


def _commits_since(repo: Path, sha: str, paths: tuple[str, ...]) -> list[str]:
    out = _git(repo, "log", "--format=%H", f"{sha}..HEAD", "--", *paths)
    return out.split() if out else []


def check_provenance(
    ds: str,
    *,
    version: str,
    repo: Path = ROOT,
    results_dir: Path | None = None,
    thresholds_file: Path | None = None,
    accepted_file: Path = ACCEPTED_FILE,
) -> dict[str, Any]:
    """Raise `ProvenanceError` listing every problem, or return the attestation for `version`."""
    results_dir = results_dir or repo / "results" / "M02" / ds
    thresholds_file = thresholds_file or repo / "config" / f"thresholds_{ds}.yaml"
    problems: list[str] = []

    train = _load(results_dir / "train.json", problems)
    feats = _load(results_dir / "features.json", problems)
    train_sha = _run_record(train, "train.json", problems)
    feat_sha = _run_record(feats, "features.json", problems)

    accepted: dict[str, dict[str, Any]] = {}
    if accepted_file.is_file():
        for e in yaml.safe_load(accepted_file.read_text()).get("accepted") or []:
            accepted[str(e["sha"])] = {
                "reason": str(e["reason"]),
                "applies_to": e.get("applies_to") or ["train", "features"],
            }
    else:
        problems.append(f"{accepted_file.name} is missing")

    used: list[dict[str, str]] = []
    for record, key, sha, paths in (
        ("train.json", "train", train_sha, MODEL_PATHS),
        ("features.json", "features", feat_sha, FEATURE_PATHS),
    ):
        if sha is None:
            continue
        # `git log sha..HEAD` only sees commits reachable from HEAD: a recorded SHA on another
        # branch (or a rewritten one) would hide its changes, so it must be an ancestor
        if subprocess.run(
            ["git", "merge-base", "--is-ancestor", sha, "HEAD"], cwd=repo, capture_output=True
        ).returncode:
            problems.append(f"the {record} SHA {sha[:10]} is not an ancestor of HEAD")
            continue
        for c in _commits_since(repo, sha, paths):
            if c in accepted and key in accepted[c]["applies_to"]:
                if not any(u["sha"] == c for u in used):
                    used.append({"sha": c, "reason": accepted[c]["reason"]})
            else:
                problems.append(
                    f"commit {c} changed {'/'.join(paths)} after the {record} SHA {sha[:10]} "
                    f"and is not on {accepted_file.name} for {key}"
                )

    if _git(repo, "status", "--porcelain", "--", *MODEL_PATHS):
        problems.append(f"uncommitted changes under {', '.join(MODEL_PATHS)}")

    if train is not None:
        recorded = str(train.get("selection", {}).get("model_version"))
        if recorded != str(version):
            problems.append(
                f"version {version} was asked for, train.json was written for {recorded}"
            )
    if thresholds_file.is_file():
        thr = str(yaml.safe_load(thresholds_file.read_text()).get("meta", {}).get("model_version"))
        if thr != str(version):
            problems.append(f"version {version} was asked for, {thresholds_file.name} is for {thr}")
    else:
        problems.append(f"{thresholds_file.name} is missing")

    if problems:
        raise ProvenanceError(
            f"model aml-xgb v{version} ({ds}) is not provably reproducible:\n  - "
            + "\n  - ".join(problems)
        )
    return {
        "dataset": ds,
        "model_version": str(version),
        "train_git_sha": train_sha,
        "train_mlflow_run_id": (train or {}).get("selection", {}).get("mlflow_run_id"),
        "feature_git_sha": feat_sha,
        "head_git_sha": _git(repo, "rev-parse", "HEAD"),
        "accepted_commits_used": used,
    }


def attest(ds: str, version: str, tracking_uri: str, **kw: Any) -> dict[str, Any]:
    """`check_provenance` plus the MLflow run id of the version, so the attestation names a run."""
    import mlflow

    from ml import registry

    att = check_provenance(ds, version=version, **kw)
    mlflow.set_tracking_uri(tracking_uri)
    att["run_id"] = mlflow.MlflowClient().get_model_version(registry.MODEL_NAME, version).run_id
    # the registry is read live: without this a rebuilt registry whose v3 is another run would be
    # attested under its own run id and pass `check_run` (review finding)
    if att["run_id"] != att["train_mlflow_run_id"]:
        raise ProvenanceError(
            f"model aml-xgb v{version}: the registry points at run {att['run_id']}, "
            f"train.json recorded run {att['train_mlflow_run_id']}"
        )
    return att


def check_run(attestation_file: Path, version: str, run_id: str) -> None:
    """Refuse a version whose MLflow run is not the one that was attested (a rebuilt registry)."""
    doc = json.loads(attestation_file.read_text())
    for v in doc["versions"]:
        if str(v["model_version"]) == str(version):
            if v.get("run_id") != run_id:
                raise ProvenanceError(
                    f"model v{version} is attested for run {v.get('run_id')}, not run {run_id}"
                )
            return
    raise ProvenanceError(f"model v{version} is not attested")


def attested_versions(attestation_file: Path) -> set[str]:
    """The versions a scorer may load, from the attestation the host gate wrote."""
    doc = json.loads(attestation_file.read_text())
    return {str(v["model_version"]) for v in doc["versions"]}


def main(argv: list[str] | None = None) -> int:
    """`python -m services.common.provenance --ds hi_small --version 3 [--out FILE]`.

    Runs the gate for each version and writes the attestation the scorer reads. Exit 1 if refused.
    """
    import argparse
    from datetime import UTC, datetime

    p = argparse.ArgumentParser(description=main.__doc__.splitlines()[0])
    p.add_argument("--ds", default="hi_small")
    p.add_argument("--version", action="append", required=True)
    p.add_argument("--out", type=Path)
    args = p.parse_args(argv)
    try:
        atts = [attest(args.ds, v, settings.MLFLOW_URI) for v in args.version]
    except ProvenanceError as exc:
        print(exc)
        return 1
    out = args.out or ROOT / "results" / "M05" / args.ds / "attestation.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    doc = {
        "versions": atts,
        "timestamp": datetime.now(UTC).isoformat(timespec="seconds"),
        "what": "model versions the gate found reproducible from their recorded runs (D51, D59)",
    }
    out.write_text(json.dumps(doc, indent=2) + "\n")
    print(f"attested {args.version} -> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
