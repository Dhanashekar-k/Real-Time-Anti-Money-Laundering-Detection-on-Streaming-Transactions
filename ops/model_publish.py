"""Put the local champion (aml-xgb v3) and its provenance attestation into the cluster's MLflow.

    python -m ops.model_publish --target eks|kind [--version 3] [--attestation FILE]

`make cloud-model-publish` (EKS, behind a banner and `yes`) and `make kind-rehearsal` run this. The
scorer is unchanged: it loads `models:/aml-xgb/<v>` through an MLflow server and refuses a version
unless the attestation names THAT MLflow run id (services/common/provenance.py:check_run). A run
registered by the usual client call would get a new id in the cluster's registry, so the run's own
rows are COPIED from the local registry's database (same run id), and the artifacts are copied
through the two servers' artifact APIs (no S3 client here). Both ends are then hashed.

What it does, in order (and refuses before the first write if any check fails):
  1. the attestation file exists, names version V, and V's run is the local registry's `champion`;
  2. both registries are on the same MLflow database revision;
  3. the rows of that run, its logged model, the registered model, version V and the alias are
     copied in ONE transaction (existing rows for those keys are replaced, so a repeat is safe);
  4. every artifact file of the run and of the logged model is downloaded from the local server,
     uploaded to the cluster's, downloaded again, and the SHA-256 of all three must agree;
  5. the attestation file goes into the ConfigMap `scorer-attestation` byte for byte and is read
     back and hashed;
  6. the check the scorer makes (alias -> version -> run id == the attested one) is repeated here.
The record `results/M14/model_publish_<target>.json` has every hash. Records are kept per session:
Session A's (two banks) is `results/M09/model_publish_eks.json`; this layout (three banks, M14)
writes to RECORD_DIR, so a later publish cannot overwrite it. A later session changes RECORD_DIR
(or passes --out-dir) and leaves the earlier directory alone.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
MODEL_NAME = "aml-xgb"
ALIAS = "champion"
RECORD_DIR = ROOT / "results" / "M14"  # this layout's session; M09 holds Session A's record
DEFAULT_ATTESTATION = ROOT / "results" / "M05" / "hi_small" / "attestation.json"
KUBECONFIGS = {
    "eks": ROOT / "var" / "kube" / "scale.config",
    "kind": ROOT / "var" / "kube" / "kind.config",
}
NAMESPACE = "aml"
CONFIGMAP = "scorer-attestation"
LOCAL_MLFLOW = os.environ.get("AML_LOCAL_MLFLOW") or "http://localhost:5001"
LOCAL_PG = {
    "host": os.environ.get("AML_PG_HOST", "localhost"),
    "port": int(os.environ.get("AML_PG_PORT", "5432")),
    "user": "postgres",
    "password": os.environ.get("AML_PG_PASSWORD", "postgres"),  # the compose stack's dev default
    "dbname": "mlflow",
}


class PublishError(RuntimeError):
    """A precondition failed; nothing was written."""


# --- pure helpers (unit-tested) -------------------------------------------------------------------


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def hash_tree(root: Path) -> dict[str, str]:
    """{relative path: sha256} of every file under `root`."""
    return {
        str(p.relative_to(root)): sha256_file(p) for p in sorted(root.rglob("*")) if p.is_file()
    }


def attested_run(attestation: Mapping[str, Any], version: str) -> str:
    """The MLflow run id the attestation names for `version`."""
    for v in attestation.get("versions", []):
        if str(v.get("model_version")) == str(version):
            run = v.get("run_id")
            if not run:
                raise PublishError(f"the attestation names no run id for v{version}")
            return str(run)
    raise PublishError(f"the attestation does not attest model v{version}")


def row_plan(*, run_id: str, model_id: str | None, experiment_id: str, name: str, version: str,
             alias: str) -> list[tuple[str, str, tuple[Any, ...]]]:  # fmt: skip
    """(table, WHERE clause, parameters) for every row set that moves, in INSERT order (parents
    first). The delete runs in reverse. All of them are keyed by what identifies this one model."""
    plan: list[tuple[str, str, tuple[Any, ...]]] = [
        ("experiments", "experiment_id = %s", (int(experiment_id),)),
        ("experiment_tags", "experiment_id = %s", (int(experiment_id),)),
        ("runs", "run_uuid = %s", (run_id,)),
        ("params", "run_uuid = %s", (run_id,)),
        ("metrics", "run_uuid = %s", (run_id,)),
        ("latest_metrics", "run_uuid = %s", (run_id,)),
        ("tags", "run_uuid = %s", (run_id,)),
    ]
    if model_id:
        plan += [
            ("logged_models", "model_id = %s", (model_id,)),
            ("logged_model_params", "model_id = %s", (model_id,)),
            ("logged_model_tags", "model_id = %s", (model_id,)),
            ("logged_model_metrics", "model_id = %s", (model_id,)),
        ]
    plan += [
        ("registered_models", "name = %s", (name,)),
        ("registered_model_tags", "name = %s", (name,)),
        ("model_versions", "name = %s AND version = %s", (name, int(version))),
        ("model_version_tags", "name = %s AND version = %s", (name, int(version))),
        ("registered_model_aliases", "name = %s AND alias = %s", (name, alias)),
    ]
    return plan


def load_script(plan: Sequence[tuple[str, str, tuple[Any, ...]]], data: Mapping[str, str]) -> str:
    """The SQL the cluster's psql runs: one transaction that deletes this model's rows (children
    first) and loads the copied ones with COPY ... FROM stdin (text format, as COPY TO wrote it)."""
    out = ["BEGIN;"]
    for table, where, params in reversed(plan):
        out.append(f"DELETE FROM {table} WHERE {_literal(where, params)};")
    for table, _where, _params in plan:
        text = data.get(table, "")
        if not text:
            continue
        out.append(f"COPY {table} FROM stdin;")
        out.append(text.rstrip("\n"))
        out.append("\\.")
    out.append(
        "SELECT setval(pg_get_serial_sequence('experiments', 'experiment_id'), "
        "GREATEST((SELECT max(experiment_id) FROM experiments), 1));"
    )
    out.append("COMMIT;")
    return "\n".join(out) + "\n"


def _literal(where: str, params: Sequence[Any]) -> str:
    """Fill %s with SQL literals (ints and the model's own ids/names; never user text)."""
    parts = where.split("%s")
    out = parts[0]
    for value, rest in zip(params, parts[1:], strict=True):
        if isinstance(value, int):
            out += str(value)
        else:
            out += "'" + str(value).replace("'", "''") + "'"
        out += rest
    return out


def compare_hashes(
    local: Mapping[str, str], uploaded_back: Mapping[str, str], label: str
) -> list[str]:
    """Problems (empty = byte-identical file set)."""
    problems = []
    for name in sorted(set(local) | set(uploaded_back)):
        if name not in uploaded_back:
            problems.append(f"{label}: {name} did not arrive")
        elif name not in local:
            problems.append(f"{label}: {name} is extra in the cluster")
        elif local[name] != uploaded_back[name]:
            problems.append(
                f"{label}: {name} differs ({local[name][:12]} vs {uploaded_back[name][:12]})"
            )
    return problems


# --- thin IO -------------------------------------------------------------------------------------


@dataclass
class Target:
    name: str
    kubeconfig: Path

    def kubectl(self, *args: str, **kw: Any) -> subprocess.CompletedProcess:
        return subprocess.run(
            ["kubectl", "--kubeconfig", str(self.kubeconfig), *args], check=True, **kw
        )


def _local_connection() -> Any:
    import psycopg

    return psycopg.connect(**LOCAL_PG)


def _local_rows(plan: Sequence[tuple[str, str, tuple[Any, ...]]]) -> dict[str, str]:
    data: dict[str, str] = {}
    import psycopg

    with _local_connection() as conn, psycopg.ClientCursor(conn) as cur:
        for table, where, params in plan:
            sql = cur.mogrify(f"SELECT * FROM {table} WHERE {where}", params)
            chunks = []
            with cur.copy(f"COPY ({sql}) TO STDOUT") as copy:
                chunks = [bytes(c) for c in copy]
            data[table] = b"".join(chunks).decode()
    return data


def _local_facts(version: str) -> dict[str, Any]:
    with _local_connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT run_id, source FROM model_versions WHERE name = %s AND version = %s",
            (MODEL_NAME, int(version)),
        )
        row = cur.fetchone()
        if row is None:
            raise PublishError(f"the local registry has no {MODEL_NAME} v{version}")
        run_id, source = row
        cur.execute(
            "SELECT version FROM registered_model_aliases WHERE name = %s AND alias = %s",
            (MODEL_NAME, ALIAS),
        )
        alias = cur.fetchone()
        cur.execute("SELECT experiment_id FROM runs WHERE run_uuid = %s", (run_id,))
        (experiment_id,) = cur.fetchone()
        cur.execute("SELECT model_id FROM logged_models WHERE source_run_id = %s", (run_id,))
        models = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT version_num FROM alembic_version")
        (revision,) = cur.fetchone()
    return {
        "run_id": run_id,
        "source": source,
        "champion_version": str(alias[0]) if alias else None,
        "experiment_id": str(experiment_id),
        "model_ids": models,
        "revision": revision,
    }


def _cluster_psql(target: Target, sql: str) -> str:
    done = target.kubectl(
        "exec", "-i", "-n", NAMESPACE, "postgres-0", "--", "psql", "-U", "postgres", "-d", "mlflow",
        "-v", "ON_ERROR_STOP=1", "-At", input=sql, capture_output=True, text=True,
    )  # fmt: skip
    return done.stdout


def _port_forward(target: Target, port: int) -> subprocess.Popen:
    proc = subprocess.Popen(
        ["kubectl", "--kubeconfig", str(target.kubeconfig), "port-forward", "-n", NAMESPACE,
         "svc/mlflow", f"{port}:5000"],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )  # fmt: skip
    import urllib.request

    for _ in range(60):
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2)
            return proc
        except Exception as exc:
            if proc.poll() is not None:
                raise PublishError(
                    "kubectl port-forward to svc/mlflow ended: " + str(proc.stderr.read())
                ) from exc
            time.sleep(1)
    proc.terminate()
    raise PublishError("the cluster's MLflow did not answer /health within 60 s")


def _download(tracking: str, uri: str, dest: Path) -> tuple[Path, dict[str, str]]:
    """Download `uri` into `dest`: the directory holding the files, and their hashes."""
    import mlflow

    mlflow.set_tracking_uri(tracking)
    dest.mkdir(parents=True, exist_ok=True)
    root = Path(mlflow.artifacts.download_artifacts(artifact_uri=uri, dst_path=str(dest)))
    return root, hash_tree(root)


def _delete(tracking: str, uri: str, paths: Sequence[str]) -> None:
    import mlflow
    from mlflow.store.artifact.artifact_repository_registry import get_artifact_repository

    mlflow.set_tracking_uri(tracking)
    repo = get_artifact_repository(uri)
    for path in paths:
        repo.delete_artifacts(path)


def _upload(tracking: str, uri: str, src: Path) -> None:
    import mlflow
    from mlflow.store.artifact.artifact_repository_registry import get_artifact_repository

    mlflow.set_tracking_uri(tracking)
    get_artifact_repository(uri).log_artifacts(str(src))


def _display(path: Path) -> str:
    try:
        return str(path.resolve().relative_to(ROOT))
    except ValueError:
        return str(path)


def publish(
    target_name: str,
    version: str,
    attestation: Path,
    out_dir: Path,
    configmap: str = CONFIGMAP,
) -> dict[str, Any]:
    target = Target(target_name, KUBECONFIGS[target_name])
    if not attestation.is_file():
        raise PublishError(
            f"{attestation} does not exist: it is written by the provenance gate "
            f"(`uv run python -m services.common.provenance --ds hi_small --version {version}`), "
            "which refuses until every commit under features/ batch/ ml/ since the model's run "
            "is on config/provenance_accepted.yaml (a human edit, D68)"
        )
    att_bytes = attestation.read_bytes()
    att = json.loads(att_bytes)
    run_id = attested_run(att, version)
    facts = _local_facts(version)
    problems = []
    if facts["run_id"] != run_id:
        problems.append(
            f"the attestation names run {run_id}, the local v{version} is run {facts['run_id']}"
        )
    if facts["champion_version"] != str(version):
        problems.append(f"the local alias {ALIAS} is v{facts['champion_version']}, not v{version}")
    if len(facts["model_ids"]) > 1:
        problems.append(f"the run has {len(facts['model_ids'])} logged models; expected 1")
    if problems:
        raise PublishError("; ".join(problems))
    model_id = facts["model_ids"][0] if facts["model_ids"] else None
    plan = row_plan(run_id=run_id, model_id=model_id, experiment_id=facts["experiment_id"],
                    name=MODEL_NAME, version=version, alias=ALIAS)  # fmt: skip

    port = 15000 + os.getpid() % 1000
    pf = _port_forward(target, port)
    cluster = f"http://127.0.0.1:{port}"
    tmp = Path(tempfile.mkdtemp(prefix="model_publish_"))
    try:
        remote_rev = _cluster_psql(target, "SELECT version_num FROM alembic_version;").strip()
        if remote_rev != facts["revision"]:
            raise PublishError(
                f"MLflow database revisions differ: local {facts['revision']}, cluster {remote_rev}"
            )
        data = _local_rows(plan)
        _cluster_psql(target, load_script(plan, data))
        rows = {t: (data[t].count("\n") if data.get(t) else 0) for t, _, _ in plan}

        # artifacts: the run's and the logged model's
        locations: dict[str, str] = {}
        with _local_connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT artifact_uri FROM runs WHERE run_uuid = %s", (run_id,))
            locations["run"] = cur.fetchone()[0]
            if model_id:
                cur.execute(
                    "SELECT artifact_location FROM logged_models WHERE model_id = %s", (model_id,)
                )
                locations["model"] = cur.fetchone()[0]
        artifacts: dict[str, Any] = {}
        for label, uri in locations.items():
            src = tmp / label / "local"
            src_root, local_hashes = _download(LOCAL_MLFLOW, uri, src)
            _upload(cluster, uri, src_root)
            _, back_hashes = _download(cluster, uri, tmp / label / "cluster")
            stale = sorted(set(back_hashes) - set(local_hashes))
            if stale:  # left by an earlier publish of other files: removed, then checked again
                _delete(cluster, uri, stale)
                shutil.rmtree(tmp / label / "cluster", ignore_errors=True)
                _, back_hashes = _download(cluster, uri, tmp / label / "cluster")
            bad = compare_hashes(local_hashes, back_hashes, label)
            if bad:
                raise PublishError("artifacts are not byte-identical: " + "; ".join(bad))
            artifacts[label] = {"uri": uri, "files": len(local_hashes), "sha256": local_hashes}

        # the attestation, byte for byte, into the ConfigMap the scorer mounts
        manifest = tmp / "cm.yaml"
        with manifest.open("w") as fh:
            target.kubectl(
                "create", "configmap", configmap, "-n", NAMESPACE,
                f"--from-file=attestation.json={attestation}",
                "--dry-run=client", "-o", "yaml", stdout=fh,
            )  # fmt: skip
        target.kubectl("apply", "-f", str(manifest))
        back = target.kubectl("get", "configmap", configmap, "-n", NAMESPACE,
                              "-o", r"jsonpath={.data.attestation\.json}",
                              capture_output=True).stdout  # fmt: skip
        if sha256_bytes(back) != sha256_bytes(att_bytes):
            raise PublishError(
                "the ConfigMap's attestation is not byte-identical to the local file"
            )

        # the scorer's own check, against the cluster's registry
        import mlflow

        mlflow.set_tracking_uri(cluster)
        mv = mlflow.MlflowClient().get_model_version_by_alias(MODEL_NAME, ALIAS)
        if str(mv.version) != str(version) or mv.run_id != run_id:
            raise PublishError(
                f"the cluster's {ALIAS} is v{mv.version} of run {mv.run_id}, "
                f"expected v{version} of {run_id}"
            )
    finally:
        pf.terminate()
        shutil.rmtree(tmp, ignore_errors=True)

    git_sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True
    ).stdout.strip()
    record = {
        "git_sha": git_sha,
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        "target": target_name,
        "model": MODEL_NAME,
        "version": str(version),
        "alias": ALIAS,
        "run_id": run_id,
        "model_id": model_id,
        "mlflow_db_revision": facts["revision"],
        "rows_copied": rows,
        "attestation": {
            "file": _display(attestation),
            "sha256": sha256_bytes(att_bytes),
            "configmap": configmap,
            "configmap_sha256": sha256_bytes(back),
        },  # fmt: skip
        "artifacts": artifacts,
        "byte_identical": True,
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"model_publish_{target_name}.json"
    path.write_text(json.dumps(record, indent=2) + "\n")
    print(f"published {MODEL_NAME} v{version} (run {run_id}) -> {path}")
    return record


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--target", required=True, choices=sorted(KUBECONFIGS))
    p.add_argument("--version", default="3")
    p.add_argument("--attestation", type=Path, default=DEFAULT_ATTESTATION)
    p.add_argument("--out-dir", type=Path, default=RECORD_DIR)
    p.add_argument(
        "--configmap", default=CONFIGMAP, help="TEST ONLY: another name keeps the scorer unblocked"
    )
    args = p.parse_args(argv)
    try:
        publish(args.target, args.version, args.attestation, args.out_dir, args.configmap)
    except PublishError as exc:
        print(f"NOT PUBLISHED: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
