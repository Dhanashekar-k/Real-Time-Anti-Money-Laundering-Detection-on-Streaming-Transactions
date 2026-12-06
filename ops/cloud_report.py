"""The EKS Session A report (M09 Part B): the cluster's counts against the local run.

    python -m ops.cloud_report [--run RUN_ID] [--timeout SECONDS]      # `make cloud-report`

It is the kind rehearsal's report (ops/kind_rehearsal.py, `step_report`) on the EKS cluster, built
from the same code (ops/pipeline_report.py: the reference, the comparison, the in-cluster
readers). Differences that matter:

* It waits until the pipeline has DRAINED, not only until the replayer Job is done (definition
  below, printed and written into the record).
* It counts COMMITTED records per topic and the control records next to them, reads alerts, cases,
  case_jobs and audit_log from the in-cluster Postgres, and folds in the offsets check of D84: a
  replay in which Kafka deleted records (a log start offset above 0) is INVALID.
* It compares with `results/M05/hi_small/idempotency.json` for the same slice, and checks that the
  attestation in the cluster is the local file (model v3, D68) and that thresholds are loaded.

The record is `results/M09/eks_session_a.json`, status PASS or FAIL with every reason. The only
AWS calls are the ones that find the cluster (Terraform output from the S3 state, `aws eks
update-kubeconfig`); everything else is kubectl against the cluster.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from ops import cloud_scale as cs
from ops import pipeline_report as pr
from stream import banks as _banks

ROOT = cs.ROOT
RESULT = pr.result_path(
    "eks_session_a.json" if len(_banks.load().banks) < 3 else "eks_session.json"
)
ATTESTATION = ROOT / "results" / "M05" / "hi_small" / "attestation.json"


def _seed_file() -> str:
    """The thresholds CSV the Postgres chart seeds (`seed.file`: A, B, C for three banks)."""
    import yaml

    values = yaml.safe_load((ROOT / "infra" / "helm" / "postgres" / "values.yaml").read_text())
    return str(values["seed"]["file"])


THRESHOLDS_SHA = ROOT / "infra" / "helm" / "postgres" / "files" / f"{_seed_file()}.sha256"
ATTESTATION_CONFIGMAP = "scorer-attestation"
WATCH_TOPICS = ("tx.canonical", "tx.features", "tx.scores")
QUIET_S = 120  # several Flink checkpoint intervals and the alert service's poll cycles
POLL_S = 15
TIMEOUT_S = 3600
FLINK_RUNNING = "RUNNING"

Run = Callable[..., Any]


def watched_text() -> str:
    return (
        "the end offsets of " + ", ".join(WATCH_TOPICS) + ", the row counts of alerts, cases, "
        "case_jobs and audit_log, and the state of the Flink job"
    )


def definition(quiet_s: int = QUIET_S, poll_s: int = POLL_S, timeout_s: int = TIMEOUT_S) -> str:
    return pr.drained_definition(
        watched_text(),
        quiet_s=quiet_s,
        poll_s=poll_s,
        timeout_s=timeout_s,
        extra=("every replayer Job has completed, the Flink job is RUNNING, and "),
    )


def make_kubectl(kubeconfig: Path, run: Run | None = None) -> pr.Kubectl:
    run = run or cs._sh

    def kubectl(*args: str, **kw: Any) -> Any:
        return run(["kubectl", "--kubeconfig", str(kubeconfig), *args], **kw)

    return kubectl


# --- readers ---


def parse_jobs(doc: Mapping[str, Any]) -> list[dict[str, Any]]:
    jobs = []
    for item in doc.get("items", []):
        containers = item.get("spec", {}).get("template", {}).get("spec", {}).get("containers", [])
        jobs.append(
            {
                "name": item["metadata"]["name"],
                "succeeded": int(item.get("status", {}).get("succeeded", 0) or 0),
                "failed": int(item.get("status", {}).get("failed", 0) or 0),
                "args": containers[0].get("args", []) if containers else [],
            }
        )
    return jobs


def jobs_completed(jobs: Sequence[Mapping[str, Any]]) -> bool:
    """At least one replayer Job, and every one of them has succeeded."""
    return bool(jobs) and all(j["succeeded"] >= 1 for j in jobs)


def replayer_jobs(kubectl: pr.Kubectl) -> list[dict[str, Any]]:
    out = kubectl(
        "get", "jobs", "-n", "aml", "-l", "app.kubernetes.io/name=replayer", "-o", "json",
        capture_output=True, text=True,
    )  # fmt: skip
    return parse_jobs(json.loads(pr.text_of(out)))


def flink_state(kubectl: pr.Kubectl) -> str:
    out = kubectl(
        "get", "flinkdeployment", "features", "-n", "aml", "-o",
        "jsonpath={.status.jobStatus.state}", capture_output=True, text=True,
    )  # fmt: skip
    return pr.text_of(out).strip() or "UNKNOWN"


def kube_version(kubectl: pr.Kubectl) -> str:
    out = kubectl("version", "-o", "json", capture_output=True, text=True)
    return json.loads(pr.text_of(out))["serverVersion"]["gitVersion"]


def attestation_check(kubectl: pr.Kubectl, local: Path = ATTESTATION) -> dict[str, Any]:
    """The ConfigMap the scorer mounts, byte for byte against the local attestation (D68)."""
    cluster = pr.text_of(
        kubectl(
            "get",
            "configmap",
            ATTESTATION_CONFIGMAP,
            "-n",
            "aml",
            "-o",
            r"jsonpath={.data.attestation\.json}",
            capture_output=True,
            text=True,
        )  # fmt: skip
    )
    have = local.read_bytes() if local.is_file() else None
    cluster_sha = hashlib.sha256(cluster.encode()).hexdigest() if cluster else None
    local_sha = hashlib.sha256(have).hexdigest() if have is not None else None
    versions: list[str] = []
    if have is not None:  # the key the scorer reads (services/common/provenance.attested_versions)
        versions = sorted(str(v["model_version"]) for v in json.loads(have).get("versions", []))
    return {
        "configmap": ATTESTATION_CONFIGMAP,
        "local_file": str(local.relative_to(ROOT)) if local.is_relative_to(ROOT) else str(local),
        "local_sha256": local_sha,
        "cluster_sha256": cluster_sha,
        "equal": bool(local_sha) and local_sha == cluster_sha,
        "attested_versions": versions,
    }


def thresholds_check(kubectl: pr.Kubectl, sha_file: Path = THRESHOLDS_SHA) -> dict[str, Any]:
    out = kubectl(
        "exec", "-n", "aml", "postgres-0", "--", "psql", "-U", "postgres", "-d", "aml",
        "-At", "-c", "SELECT count(*) FROM bank_thresholds", capture_output=True, text=True,
    )  # fmt: skip
    digest = sha_file.read_text().split()[0] if sha_file.is_file() else None
    return {
        "rows_in_bank_thresholds": int(pr.text_of(out).strip()),
        "loaded_from": f"infra/helm/postgres/files/{_seed_file()} (sha256 checked before load)",
        "csv_sha256": digest,
    }


def latest_replay_record(run_id: str | None, results: Path | None = None) -> Path | None:
    folder = results or ROOT / "results" / "M09"
    if run_id:
        path = folder / f"eks_replay_{run_id}.json"
        return path if path.is_file() else None
    found = sorted(folder.glob("eks_replay_*.json"), key=lambda p: p.stat().st_mtime)
    return found[-1] if found else None


# --- the judgement (pure) ---


def differing(comparison: Mapping[str, Any]) -> list[str]:
    return [
        f"{k}: expected {r['expected']}, got {r['got']}"
        for k, r in comparison["rows"].items()
        if r["equal"] is False
    ]


def judge(
    *,
    drained: bool,
    comparison: Mapping[str, Any],
    offsets: Mapping[str, Any],
    replay_record_status: str | None,
    attestation: Mapping[str, Any],
    thresholds: Mapping[str, Any],
    committed: Mapping[str, Mapping[str, int]],
) -> list[str]:
    """Every reason the run is not a PASS; empty = PASS."""
    why = []
    if not drained:
        why.append("the pipeline did not drain within the timeout")
    if offsets["status"] == "INVALID":
        parts = []
        if offsets["topics_with_deleted_records"]:
            parts.append(
                f"Kafka deleted records in {sorted(offsets['topics_with_deleted_records'])}"
            )
        if not offsets["replayer_job_completed"]:
            parts.append("a replayer Job has not completed")
        why.append("INVALID offsets check: " + "; ".join(parts))
    if replay_record_status == "INVALID":
        why.append("the replay record written by `make cloud-replay` is INVALID")
    if not comparison["all_equal"]:
        why.append("counts differ from the local run: " + "; ".join(differing(comparison)))
    if not attestation["equal"]:
        why.append("the attestation in the cluster is not the local file (or is missing)")
    if thresholds["rows_in_bank_thresholds"] == 0:
        why.append("bank_thresholds is empty in the cluster")
    feats, scores = committed["tx.features"]["records"], committed["tx.scores"]["records"]
    if feats != scores:
        why.append(f"tx.scores holds {scores} committed records, tx.features {feats}")
    return why


AGENT_ACTOR = "system:agent"  # the draft worker's audit actor (contracts/postgres_schema.sql)
AGENT_AUDIT_SQL = (
    f"SELECT action, count(*) FROM audit_log WHERE actor = '{AGENT_ACTOR}' "
    "GROUP BY action ORDER BY action"
)


def agent_audit_rows(kubectl: pr.Kubectl) -> dict[str, Any]:
    """The audit_log rows the draft worker wrote (actor `system:agent`), by action. The local
    reference run had no worker, so these are not part of what the pipeline is compared on; any
    other actor's extra row still shows as a difference."""
    out = kubectl(
        "exec", "-n", "aml", "postgres-0", "--", "psql", "-U", "postgres", "-d", "aml",
        "-At", "-F", ",", "-c", AGENT_AUDIT_SQL, capture_output=True, text=True,
    )  # fmt: skip
    by_action = {}
    for line in pr.text_of(out).strip().splitlines():
        action, n = line.rsplit(",", 1)
        by_action[action] = int(n)
    return {"actor": AGENT_ACTOR, "rows": sum(by_action.values()), "by_action": by_action}


def got_counts(
    committed: Mapping[str, Mapping[str, int]], pg: Mapping[str, int]
) -> dict[str, int | None]:
    return {
        "canonical": committed["tx.canonical"]["records"],
        "features": committed["tx.features"]["records"],
        "scores": committed["tx.scores"]["records"],
        **pg,
    }


# --- the report ---


def build_report(
    kubeconfig: Path,
    *,
    profile: str,
    run: Run | None = None,
    run_id: str | None = None,
    quiet_s: int = QUIET_S,
    poll_s: int = POLL_S,
    timeout_s: int = TIMEOUT_S,
    clock: Callable[[], float] = time.time,
    sleep: Callable[[float], None] = time.sleep,
    say: Callable[..., None] = print,
    provenance: Mapping[str, Any] | None = None,
    reference_path: Path | None = None,
    results_dir: Path | None = None,
    attestation_path: Path = ATTESTATION,
    thresholds_sha: Path = THRESHOLDS_SHA,
) -> dict[str, Any]:
    started = clock()
    run = run or cs._sh
    kubectl = make_kubectl(kubeconfig, run)
    reference_path = reference_path or pr.reference_path()
    expected = pr.expected_counts(json.loads(reference_path.read_text()))
    say("DRAINED, as this report defines it:", definition(quiet_s, poll_s, timeout_s))

    box: dict[str, Any] = {"jobs": [], "flink": "UNKNOWN"}

    def sample() -> dict[str, Any]:
        box["jobs"] = replayer_jobs(kubectl)
        box["flink"] = flink_state(kubectl)
        state: dict[str, Any] = {t: pr.topic_total(kubectl, t) for t in WATCH_TOPICS}
        state.update(pr.pg_counts(kubectl))
        state["flink"] = box["flink"]
        return state

    def ready() -> bool:
        return jobs_completed(box["jobs"]) and box["flink"] == FLINK_RUNNING

    drain: dict[str, Any]
    try:
        drain = pr.wait_drained(
            sample, ready=ready, quiet_s=quiet_s, timeout_s=timeout_s, poll_s=poll_s,
            clock=clock, sleep=sleep, say=say,
        )  # fmt: skip
        drain["drained"] = True
    except pr.NotDrained as exc:
        drain = {"drained": False, "state": exc.state, "waited_s": round(clock() - started)}
        say(f"NOT DRAINED: {exc}", file=sys.stderr)

    committed = {t: pr.committed_counts(kubectl, t) for t in WATCH_TOPICS}
    pg = pr.pg_counts(kubectl)
    agent = agent_audit_rows(kubectl)
    pipeline_pg = {**pg, "audit_log": pg["audit_log"] - agent["rows"]}
    try:
        lag: Any = pr.consumer_lag(kubectl)
    except subprocess.CalledProcessError as exc:  # informational, never the reason for a FAIL
        lag = f"not read: {exc}"
    comparison = pr.compare(expected, got_counts(committed, pipeline_pg))

    jobs = replayer_jobs(kubectl)
    start, end = cs.read_replay_offsets(kubeconfig, run)
    offsets = cs.replay_offsets_doc(
        run_id or "report", profile, start, end, job_completed=jobs_completed(jobs)
    )
    record_file = latest_replay_record(run_id, results_dir)
    replay_status = json.loads(record_file.read_text()).get("status") if record_file else None
    attestation = attestation_check(kubectl, attestation_path)
    thresholds = thresholds_check(kubectl, thresholds_sha)
    why = judge(
        drained=drain["drained"], comparison=comparison, offsets=offsets,
        replay_record_status=replay_status, attestation=attestation, thresholds=thresholds,
        committed=committed,
    )  # fmt: skip
    pods = pr.text_of(kubectl("get", "pods", "-A", "-o", "wide", capture_output=True, text=True))
    prov = provenance if provenance is not None else cs._provenance()
    return {
        **prov,
        "what": "EKS Session A: counts of the cluster's pipeline against the local run (D84)",
        "status": "FAIL" if why else "PASS",
        "failures": why,
        "node_profile": profile,
        "kubernetes_server": kube_version(kubectl),
        "slice": pr.SLICE,
        "reference": pr.reference_label(reference_path),
        "drained": {"definition": definition(quiet_s, poll_s, timeout_s), **drain},
        "replayer_jobs": jobs,
        "committed_records": committed,
        "postgres_counts": pg,
        "agent_audit_rows": agent,
        "audit_log_compared_on": (
            f"rows whose actor is not {AGENT_ACTOR!r} (total minus agent_audit_rows.rows); "
            "the agent's rows are reported in agent_audit_rows"
        ),
        "consumer_lag": lag,
        "consumer_lag_note": "informational: a read_committed consumer can sit one transaction "
        "marker behind the end offset, so a lag of a few per partition is not a stall",
        "comparison": comparison,
        "offsets_check": offsets,
        "replay_record": (
            {"file": str(record_file.relative_to(ROOT)), "status": replay_status}
            if record_file and record_file.is_relative_to(ROOT)
            else None
        ),
        "attestation": attestation,
        "thresholds": thresholds,
        "seconds": round(clock() - started),
        "pods": pods.splitlines(),
    }


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--run", help="run id of `make cloud-replay` (default: the newest record)")
    p.add_argument("--timeout", type=int, default=TIMEOUT_S, help="seconds to wait for the drain")
    args = p.parse_args(argv)
    out = cs._tf_outputs()
    profile = out["node_profile"]
    if profile == "none":
        print("the cluster was applied with node_profile=none: no nodes, nothing to report")
        return 1
    kubeconfig = cs._kubeconfig(out["cluster_name"])
    try:
        record = build_report(kubeconfig, profile=profile, run_id=args.run, timeout_s=args.timeout)
    except subprocess.CalledProcessError as exc:
        # a FAIL record, not a crash: the file of an earlier session must not stand for this one
        detail = (exc.stderr or "").strip() if isinstance(exc.stderr, str) else ""
        print(f"STOPPED: {exc}\n{detail}", file=sys.stderr)
        record = {
            **cs._provenance(),
            "what": "EKS Session A report: stopped before it could count",
            "status": "FAIL",
            "failures": [f"the report stopped: {exc} {detail}".strip()],
            "node_profile": profile,
        }
    RESULT.parent.mkdir(parents=True, exist_ok=True)
    RESULT.write_text(json.dumps(record, indent=2, sort_keys=True) + "\n")
    print(json.dumps({k: v for k, v in record.items() if k != "pods"}, indent=2, sort_keys=True))
    print(f"wrote {RESULT.relative_to(ROOT) if RESULT.is_relative_to(ROOT) else RESULT}")
    print(f"{record['status']}" + "".join(f"\n  - {w}" for w in record["failures"]))
    return 0 if record["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
