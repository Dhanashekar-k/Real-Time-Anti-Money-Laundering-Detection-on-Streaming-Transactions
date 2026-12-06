"""`make cloud-report`: the EKS Session A report (ops/cloud_report.py), with kubectl faked.

The fake cluster answers the commands the report sends (offsets, committed counts, psql, Jobs,
the FlinkDeployment, the ConfigMap), so every verdict is decided by data the test controls."""

import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from ops import cloud_report as cr
from ops import cloud_scale as cs
from ops import kind_rehearsal as kr
from ops import pipeline_report as pr


@pytest.fixture(autouse=True)
def _two_bank_reference(monkeypatch: pytest.MonkeyPatch) -> None:
    """These tests are written against the two-bank local record of M05 (`pr.REFERENCE`). With
    three registered banks the reports default to the M14 record (`pr.reference_path`)."""
    monkeypatch.setattr(pr, "reference_path", lambda: pr.REFERENCE)


ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.unit

ATTESTATION_TEXT = '{"versions": [{"model_version": "3", "run_id": "abc"}]}\n'
LAG_TEXT = """
GROUP        TOPIC        PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST
scorer-r1    tx.features  0          100             101             1    c            /h    id
scorer-r1    tx.features  1          50              50              0    c            /h    id
alerts       tx.scores    0          7               7               0    c            /h    id
alerts       tx.scores    1          -               -               -    -            -     -
"""


class FakeCluster:
    """What the report can ask a cluster. `moving` = samples for which tx.scores still grows."""

    def __init__(self, tmp_path: Path) -> None:
        self.tmp = tmp_path
        self.canonical = 120000
        self.features, self.features_control = 119017, 44
        self.scores = 119017
        self.pg = [19, 18, 18, 19]
        self.agent_rows: dict[str, int] = {}  # action -> rows written by system:agent
        self.start = {}  # topic -> start offset of partition 0 (default 0)
        self.job_ok_after = 0  # samples before the Job reports succeeded
        self.moving = 0
        self.flink = "RUNNING"
        self.attestation = ATTESTATION_TEXT
        self.thresholds = 5
        self.lag_fails = False
        self.calls: list[str] = []
        self.sample_no = 0

    # --- the command dispatcher -----------------------------------------------------------------
    def __call__(self, cmd, **kw):
        line = " ".join(cmd)
        self.calls.append(line)
        out = self._answer(line, cmd)
        return SimpleNamespace(stdout=out, stderr="", returncode=0)

    def _end(self, topic: str) -> int:
        if topic == "tx.scores":
            return self.scores + min(self.sample_no, self.moving) * 0 + self._grow()
        return {
            "tx.canonical": self.canonical,
            "tx.features": self.features + self.features_control,
        }.get(topic, 0)

    def _grow(self) -> int:
        return max(0, self.moving - self.sample_no) * 100

    def _answer(self, line: str, cmd) -> str:
        if "kafka-get-offsets.sh" in line:
            topic = cmd[cmd.index("--topic") + 1]
            if "--time" in cmd and cmd[cmd.index("--time") + 1] == "-2":
                return f"{topic}:0:{self.start.get(topic, 0)}\n{topic}:1:0\n"
            if topic == "tx.canonical":
                self.sample_no += 1  # one sample = one pass over the three watched topics
            return f"{topic}:0:{self._end(topic)}\n{topic}:1:0\n"
        if "get jobs" in line:
            ok = 1 if self.sample_no >= self.job_ok_after else 0
            item = {
                "metadata": {"name": "replayer-r1"},
                "status": {"succeeded": ok},
                "spec": {"template": {"spec": {"containers": [{"args": ["--max-messages", "x"]}]}}},
            }
            return json.dumps({"items": [item]})
        if "flinkdeployment" in line:
            return self.flink
        if "COUNT_TOPIC=" in line:
            topic = line.split("COUNT_TOPIC=")[1].split()[0]
            records = {
                "tx.canonical": self.canonical,
                "tx.features": self.features,
                "tx.scores": self.scores,
            }[topic]
            control = self.features_control if topic == "tx.features" else 0
            return f"junk\n{records} {records} {records + control} 0\n"
        if "bank_thresholds" in line:
            return f"{self.thresholds}\n"
        if "psql" in line and "actor = 'system:agent'" in line:
            return "".join(f"{a},{n}\n" for a, n in self.agent_rows.items())
        if "psql" in line:
            return ",".join(str(x) for x in self.pg) + "\n"
        if "kafka-consumer-groups.sh" in line:
            if self.lag_fails:
                raise subprocess.CalledProcessError(1, "kubectl", stderr="no group")
            return LAG_TEXT
        if "configmap" in line:
            return self.attestation
        if "version -o json" in line:
            return json.dumps({"serverVersion": {"gitVersion": "v1.36.4-eks"}})
        if "get pods" in line:
            return "NAMESPACE NAME\naml scorer-0\n"
        raise AssertionError(f"unexpected command: {line}")


class Clock:
    def __init__(self) -> None:
        self.t = 1000.0

    def __call__(self) -> float:
        return self.t

    def sleep(self, s: float) -> None:
        self.t += s


@pytest.fixture
def cluster(tmp_path):
    return FakeCluster(tmp_path)


def _report(cluster: FakeCluster, tmp_path: Path, **kw):
    attestation = tmp_path / "attestation.json"
    attestation.write_text(ATTESTATION_TEXT)
    sha = tmp_path / "bank_thresholds.csv.sha256"
    sha.write_text("deadbeef  bank_thresholds.csv\n")
    clock, said = Clock(), []
    record = cr.build_report(
        tmp_path / "kubeconfig",
        profile="min12",
        run=cluster,
        clock=clock,
        sleep=clock.sleep,
        say=lambda *a, **k: said.append(" ".join(str(x) for x in a)),
        provenance={"git_sha": "x" * 40, "git_dirty": False},
        results_dir=tmp_path,
        attestation_path=attestation,
        thresholds_sha=sha,
        **kw,
    )
    return record, said


# --- a PASS ---


def test_a_matching_drained_run_passes_and_records_every_count(cluster, tmp_path) -> None:
    record, said = _report(cluster, tmp_path)
    assert record["status"] == "PASS" and record["failures"] == []
    rows = record["comparison"]["rows"]
    # the numbers of the local run, read from results/M05/hi_small/idempotency.json
    assert (rows["scores"]["expected"], rows["alerts"]["expected"], rows["cases"]["expected"]) == (
        119017,
        19,
        18,
    )
    assert record["comparison"]["all_equal"] and rows["features"]["equal"] is None
    feats = record["committed_records"]["tx.features"]
    assert feats["records"] == 119017 and feats["control_records"] == 44
    assert record["committed_records"]["tx.scores"]["control_records"] == 0
    assert record["postgres_counts"] == {
        "alerts": 19, "cases": 18, "case_jobs": 18, "audit_log": 19,
    }  # fmt: skip
    assert record["offsets_check"]["status"] == "VALID"
    assert record["attestation"]["equal"] and record["attestation"]["attested_versions"] == ["3"]
    assert record["thresholds"]["rows_in_bank_thresholds"] == 5
    assert record["consumer_lag"] == {"scorer-r1": {"tx.features": 1}, "alerts": {"tx.scores": 0}}
    assert record["drained"]["drained"] is True and record["kubernetes_server"] == "v1.36.4-eks"
    assert said[0].startswith("DRAINED, as this report defines it: drained = every replayer Job")


def test_the_attested_versions_are_read_with_the_key_the_scorer_reads() -> None:
    """D105: the report read `version`, the file says `model_version`, so it recorded [None]
    (Session A's record too) while the hashes matched. The real file, not a made-up one."""
    from services.common import provenance

    real = cr.ATTESTATION
    got = cr.attestation_check(lambda *a, **k: SimpleNamespace(stdout="", stderr=""), real)
    assert got["attested_versions"] == sorted(provenance.attested_versions(real))
    assert got["attested_versions"] and None not in got["attested_versions"]


def test_the_draft_workers_audit_rows_are_reported_not_compared(cluster, tmp_path) -> None:
    """Session M14: the worker's 15 `draft_created` rows are in audit_log on the cluster and were
    not in the local run. The pipeline's rows are compared; the worker's are reported apart."""
    cluster.pg = [19, 18, 18, 19 + 15]
    cluster.agent_rows = {"draft_created": 15}
    record, _ = _report(cluster, tmp_path)
    assert record["status"] == "PASS" and record["failures"] == []
    assert record["postgres_counts"]["audit_log"] == 34  # the total is still recorded
    assert record["comparison"]["rows"]["audit_log"] == {"equal": True, "expected": 19, "got": 19}
    assert record["agent_audit_rows"] == {
        "actor": "system:agent", "rows": 15, "by_action": {"draft_created": 15},
    }  # fmt: skip


def test_an_extra_audit_row_that_is_not_the_workers_still_fails(cluster, tmp_path) -> None:
    cluster.pg = [19, 18, 18, 19 + 15 + 1]  # 15 from the worker and one from someone else
    cluster.agent_rows = {"draft_created": 15}
    record, _ = _report(cluster, tmp_path)
    assert record["status"] == "FAIL"
    assert record["failures"] == [
        "counts differ from the local run: audit_log: expected 19, got 20"
    ]


def test_the_drained_definition_is_printed_and_recorded(cluster, tmp_path) -> None:
    record, said = _report(cluster, tmp_path, quiet_s=90, poll_s=10, timeout_s=600)
    d = record["drained"]["definition"]
    for needle in (
        "every replayer Job has completed",
        "Flink job is RUNNING",
        "90 consecutive",
        "tx.canonical, tx.features, tx.scores",
        "alerts, cases, case_jobs and audit_log",
        "after 600 s",
    ):
        assert needle in d
    assert d in said[0]


# --- drained is more than "the Job completed" ---


def test_it_waits_for_the_replayer_job_before_the_quiet_period_starts(cluster, tmp_path) -> None:
    cluster.job_ok_after = 6  # the Job completes at the sixth sample; nothing moves meanwhile
    record, _ = _report(cluster, tmp_path, quiet_s=60, poll_s=15)
    assert record["status"] == "PASS"
    assert record["drained"]["samples"] >= 6 + 4  # six waiting, then 60 s of quiet at 15 s


def test_it_keeps_waiting_while_the_pipeline_still_moves_after_the_job_completed(
    cluster, tmp_path
) -> None:
    cluster.moving = 5  # tx.scores still grows for five samples after the Job is done
    record, _ = _report(cluster, tmp_path, quiet_s=60, poll_s=15)
    assert record["drained"]["samples"] >= 5 + 4
    assert record["status"] == "PASS"


def test_a_flink_job_that_is_not_running_is_not_drained(cluster, tmp_path) -> None:
    cluster.flink = "RESTARTING"
    record, _ = _report(cluster, tmp_path, quiet_s=30, poll_s=15, timeout_s=120)
    assert record["status"] == "FAIL" and record["drained"]["drained"] is False
    assert "did not drain" in record["failures"][0]


def test_a_pipeline_that_never_settles_fails_and_still_writes_the_counts(cluster, tmp_path) -> None:
    cluster.moving = 10**6
    record, _ = _report(cluster, tmp_path, quiet_s=30, poll_s=15, timeout_s=90)
    assert record["status"] == "FAIL" and record["drained"]["drained"] is False
    assert record["committed_records"]["tx.canonical"]["records"] == 120000


# --- every FAIL names its reason ---


def test_deleted_records_make_the_run_fail_and_the_offsets_check_invalid(cluster, tmp_path) -> None:
    cluster.start = {"tx.features": 4096}
    record, _ = _report(cluster, tmp_path)
    assert record["status"] == "FAIL" and record["offsets_check"]["status"] == "INVALID"
    assert record["offsets_check"]["topics_with_deleted_records"] == {"tx.features": {"0": 4096}}
    assert any("Kafka deleted records in ['tx.features']" in w for w in record["failures"])


def test_a_replayer_job_that_has_not_completed_makes_the_offsets_check_invalid(
    cluster, tmp_path
) -> None:
    cluster.job_ok_after = 10**6
    record, _ = _report(cluster, tmp_path, quiet_s=30, poll_s=15, timeout_s=60)
    assert record["offsets_check"]["replayer_job_completed"] is False
    assert any("a replayer Job has not completed" in w for w in record["failures"])


def test_a_count_that_differs_from_the_local_run_fails_and_says_which(cluster, tmp_path) -> None:
    cluster.pg = [20, 18, 18, 19]
    record, _ = _report(cluster, tmp_path)
    assert record["status"] == "FAIL"
    assert "alerts: expected 19, got 20" in " ".join(record["failures"])


def test_scores_behind_features_fails(cluster, tmp_path) -> None:
    cluster.scores = 100000
    record, _ = _report(cluster, tmp_path)
    why = " ".join(record["failures"])
    assert "tx.scores holds 100000" in why and "scores: expected 119017, got 100000" in why


def test_an_attestation_that_is_not_the_local_file_fails(cluster, tmp_path) -> None:
    cluster.attestation = '{"versions": [{"version": "2"}]}'
    record, _ = _report(cluster, tmp_path)
    assert record["status"] == "FAIL" and record["attestation"]["equal"] is False
    cluster.attestation = ""  # not published at all
    record, _ = _report(cluster, tmp_path)
    assert record["attestation"]["cluster_sha256"] is None and record["status"] == "FAIL"


def test_empty_thresholds_fail(cluster, tmp_path) -> None:
    cluster.thresholds = 0
    record, _ = _report(cluster, tmp_path)
    assert "bank_thresholds is empty" in " ".join(record["failures"])


def test_an_invalid_replay_record_fails_the_report(cluster, tmp_path) -> None:
    (tmp_path / "eks_replay_r1.json").write_text(json.dumps({"status": "INVALID"}))
    record, _ = _report(cluster, tmp_path, run_id="r1")
    assert "replay record written by `make cloud-replay` is INVALID" in " ".join(record["failures"])


def test_consumer_lag_is_information_not_a_verdict(cluster, tmp_path) -> None:
    cluster.lag_fails = True
    record, _ = _report(cluster, tmp_path)
    assert record["status"] == "PASS" and record["consumer_lag"].startswith("not read")


# --- main ---


def test_main_writes_a_fail_record_when_kubectl_stops_the_report(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(cr, "RESULT", tmp_path / "eks_session_a.json")
    (tmp_path / "eks_session_a.json").write_text('{"status": "PASS"}')  # an earlier session's
    monkeypatch.setattr(cs, "_tf_outputs", lambda: {"node_profile": "min12", "cluster_name": "c"})
    monkeypatch.setattr(cs, "_kubeconfig", lambda c: tmp_path / "kc")
    monkeypatch.setattr(cs, "_provenance", lambda: {"git_sha": "x"})

    def boom(cmd, **kw):
        raise subprocess.CalledProcessError(1, cmd, stderr="Error from server: no such pod")

    monkeypatch.setattr(cs, "_sh", boom)
    assert cr.main([]) == 1
    saved = json.loads((tmp_path / "eks_session_a.json").read_text())
    assert saved["status"] == "FAIL" and "the report stopped" in saved["failures"][0]
    assert "no such pod" in saved["failures"][0]


def test_main_refuses_the_probe_cluster(monkeypatch, capsys) -> None:
    monkeypatch.setattr(cs, "_tf_outputs", lambda: {"node_profile": "none", "cluster_name": "c"})
    monkeypatch.setattr(cs, "_kubeconfig", lambda c: pytest.fail("kubeconfig for a probe"))
    assert cr.main([]) == 1
    assert "no nodes" in capsys.readouterr().out


# --- the shared code is shared ---


def test_the_kind_report_and_the_eks_report_use_the_same_functions() -> None:
    assert kr.compare is pr.compare and kr.expected_counts is pr.expected_counts
    assert kr.sum_offsets is pr.sum_offsets and kr.SLICE is pr.SLICE
    assert kr.REFERENCE == pr.REFERENCE
    kind_src = (ROOT / "ops" / "kind_rehearsal.py").read_text()
    eks_src = (ROOT / "ops" / "cloud_report.py").read_text()
    for name in ("COUNT_SCRIPT = ", "def compare(", "def expected_counts(", "def sum_offsets("):
        assert name not in kind_src and name not in eks_src, name
    assert "pr.committed_counts(kubectl" in kind_src and "pr.committed_counts(kubectl" in eks_src
    assert "pr.pg_counts(kubectl" in kind_src and "pr.pg_counts(kubectl" in eks_src


def test_both_reports_replay_the_slice_of_the_local_reference() -> None:
    ref = json.loads(pr.REFERENCE.read_text())
    assert ref["pipeline"]["pacing"] == f"rate:{pr.SLICE['rate']}"


# --- the readers ---


def test_parse_consumer_groups_sums_lag_per_group_and_topic_and_skips_dashes() -> None:
    assert pr.parse_consumer_groups(LAG_TEXT) == {
        "scorer-r1": {"tx.features": 1},
        "alerts": {"tx.scores": 0},
    }


def test_parse_committed_derives_control_records() -> None:
    got = pr.parse_committed("noise\n119017 119017 119061 0\n")
    assert got["records"] == 119017 and got["control_records"] == 44


def test_wait_drained_returns_the_settled_state_and_raises_at_the_deadline() -> None:
    clock = Clock()
    states = iter([{"a": 1}, {"a": 2}] + [{"a": 3}] * 50)
    got = pr.wait_drained(
        lambda: next(states), quiet_s=30, poll_s=10, timeout_s=300, clock=clock,
        sleep=clock.sleep, say=lambda *a, **k: None,
    )  # fmt: skip
    assert got["state"] == {"a": 3} and got["samples"] >= 5
    clock2 = Clock()
    counter = iter(range(10**6))
    with pytest.raises(pr.NotDrained) as caught:
        pr.wait_drained(
            lambda: {"n": next(counter)}, quiet_s=30, poll_s=10, timeout_s=100, clock=clock2,
            sleep=clock2.sleep, say=lambda *a, **k: None,
        )  # fmt: skip
    assert "still moving" in str(caught.value) and "n" in caught.value.state


def test_jobs_completed_needs_at_least_one_job_and_every_job() -> None:
    assert not cr.jobs_completed([])
    assert not cr.jobs_completed([{"succeeded": 1}, {"succeeded": 0}])
    assert cr.jobs_completed([{"succeeded": 1}])


# --- the Make target and the banner ---


def test_make_cloud_report_asks_yes_first_and_passes_run_and_timeout() -> None:
    out = subprocess.run(
        ["make", "-n", "cloud-report", "RUN=r0101", "TIMEOUT=900"],
        cwd=ROOT, capture_output=True, text=True, check=True,
    ).stdout  # fmt: skip
    assert out.index("banner report") < out.index("ops.cloud_report")
    assert "--run r0101" in out and "--timeout 900" in out


def test_the_report_banner_says_it_is_read_only_and_that_the_nodes_keep_billing() -> None:
    text = "\n".join(cs.banner_lines("report", "min12"))
    assert "read-only" in text and "keep billing" in text and "min12" in text


# --- the runbook says what the code does ---


def test_the_runbook_replay_command_is_the_slice_of_both_reports() -> None:
    runbook = (ROOT / "docs" / "runbook_session_a.md").read_text()
    assert 'make cloud-replay SETS="' + " ".join(pr.session_a_sets()) + '"' in runbook
    assert set(pr.session_a_sets()) <= set(kr.replay_sets(warehouse=Path("/w"), pg_password="p"))


def test_the_runbook_quotes_the_numbers_of_the_local_reference_and_the_cost_table() -> None:
    runbook = " ".join((ROOT / "docs" / "runbook_session_a.md").read_text().split())
    exp = pr.expected_counts(json.loads(pr.REFERENCE.read_text()))
    assert f"{exp['scores']:,} scores, {exp['alerts']} alerts, {exp['cases']} cases" in runbook
    row = cs.cost_table()["profiles"]["min12"]["usd_per_hour"]
    assert f"${float(row['total']):.2f} per hour" in runbook
    for part, label in (("nodes", "nodes"), ("eks_control_plane", "EKS control plane"),
                        ("public_ipv4", "public IPv4"), ("ebs", "EBS")):  # fmt: skip
        assert f"{label} ${row[part]}" in runbook, part
    planned = cs.cost_table()["profiles"]["min12"]["sessions_usd"]["A (bring-up and smoke test)"]
    assert f"${planned}" in runbook


def test_the_runbook_names_every_limit_the_code_enforces() -> None:
    runbook = (ROOT / "docs" / "runbook_session_a.md").read_text()
    assert cs.REPLAY_WAIT.removesuffix("s").replace("000", ",000") in runbook  # 15,000 s
    assert f"{cr.QUIET_S} consecutive" in runbook and f"{cr.TIMEOUT_S} s" in runbook
    assert cs.APPS_READY_TIMEOUT.removesuffix("m") + " min" in runbook
    images = json.loads(json.dumps(__import__("yaml").safe_load(
        (ROOT / "infra" / "docker" / "images.yaml").read_text())))["images"]  # fmt: skip
    assert f"all {len(images)} images" in runbook


def test_three_registered_banks_compare_with_the_three_bank_record(monkeypatch) -> None:
    monkeypatch.undo()  # the autouse fixture's patch
    from stream import banks

    want = pr.REFERENCE_OWNERS3 if len(banks.load().banks) > 2 else pr.REFERENCE
    assert pr.reference_path() == want
    assert "local_reference_owners3" in str(pr.REFERENCE_OWNERS3)
    assert pr.reference_label(pr.REFERENCE).startswith("results/M05/hi_small/idempotency.json")


def test_features_is_never_compared_to_the_local_end_offsets() -> None:
    """End offsets include transaction markers, whose number follows the checkpoint cadence."""
    ref = {"pipeline": {"after_1": {"alerts": 1, "cases": 1, "case_jobs": 1, "audit_log": 1},
                        "drain_1": {"canonical": 5, "features": 119785, "scores": 4}}}  # fmt: skip
    assert pr.expected_counts(ref)["features"] is None
