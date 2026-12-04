"""M04: submitting, waiting for and stopping the feature job (ops/flink_job.py).

Nothing here starts Docker or Flink: the command runner and the REST reader are injected. What is
pinned is the command line that would run, the argument names against JobConfig.java (so the two
cannot drift apart silently), and the refusals (a second job, a failed job, a missing jar).
"""

import re
from pathlib import Path
from typing import Any

import pytest

from ops import flink_job
from ops.flink_job import (
    JobFailed,
    build_job_args,
    deploy,
    parse_interval_ms,
    parse_job_id,
    run_command,
    stop,
    wait_finished,
)

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
JOB_ID = "a" * 32
OTHER_ID = "b" * 32


# --- the checkpoint interval ("CKPT=5s") --------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "ms"),
    [("5s", 5000), ("1s", 1000), ("10s", 10000), ("500ms", 500), ("1m", 60000), (" 5s ", 5000)],
)
def test_interval_units(text: str, ms: int) -> None:
    assert parse_interval_ms(text) == ms


@pytest.mark.parametrize("bad", ["", "5", "0s", "-1s", "abc", "5h", "1.5s", "s"])
def test_a_bad_interval_is_refused(bad: str) -> None:
    with pytest.raises(ValueError, match="interval"):
        parse_interval_ms(bad)


# --- the job arguments ---------------------------------------------------------------------------


def _args(**kw: Any) -> list[str]:
    base: dict[str, Any] = {"mode": "eos", "checkpoint_ms": 5000, "run_id": "r1"}
    return build_job_args(**{**base, **kw})


def _as_dict(args: list[str]) -> dict[str, str]:
    assert len(args) % 2 == 0
    return {args[i].removeprefix("--"): args[i + 1] for i in range(0, len(args), 2)}


def test_the_default_arguments_name_the_compose_services() -> None:
    a = _as_dict(_args())
    assert a["bootstrap"] == "redpanda:9092"  # as the Flink containers see Redpanda
    assert a["registry"] == "http://redpanda:8081"
    assert a["mode"] == "eos" and a["checkpoint-ms"] == "5000" and a["run-id"] == "r1"
    assert a["checkpoint-dir"] == "file:///flink-checkpoints"
    assert a["bounded"] == "false"


def test_a_bounded_run_is_the_correctness_path_and_has_idleness_off() -> None:
    a = _as_dict(_args(bounded=True))
    assert a["bounded"] == "true" and a["idleness-ms"] == "0"


def test_an_unbounded_run_keeps_idleness_on_unless_told_otherwise() -> None:
    assert _as_dict(_args())["idleness-ms"] == "10000"  # D18: the real-time default
    assert _as_dict(_args(idleness_ms=0))["idleness-ms"] == "0"
    assert _as_dict(_args(idleness_ms=30000))["idleness-ms"] == "30000"


def test_a_bounded_run_with_idleness_on_is_refused_unless_asked_for_explicitly() -> None:
    # the ablation (D18) needs idleness on in a bounded run; it must be a deliberate choice
    assert _as_dict(_args(bounded=True, idleness_ms=10000))["idleness-ms"] == "10000"


def test_prefixes_are_passed_only_when_given() -> None:
    a = _as_dict(_args(topic_prefix="rs.", output_prefix="rs.run3."))
    assert a["topic-prefix"] == "rs." and a["output-prefix"] == "rs.run3."
    assert "topic-prefix" not in _as_dict(_args()) and "output-prefix" not in _as_dict(_args())


def test_ooo_and_parallelism_are_passed_when_given() -> None:
    a = _as_dict(_args(ooo_ms=600000, parallelism=2))
    assert a["ooo-ms"] == "600000" and a["parallelism"] == "2"
    assert "ooo-ms" not in _as_dict(_args())


@pytest.mark.parametrize("mode", ["", "exactly", "EOS"])
def test_a_bad_mode_is_refused(mode: str) -> None:
    with pytest.raises(ValueError, match="mode"):
        _args(mode=mode)


def test_alo_is_accepted() -> None:
    assert _as_dict(_args(mode="alo"))["mode"] == "alo"


def test_every_argument_name_exists_in_jobconfig_java() -> None:
    java = (
        ROOT / "stream/flink-features/src/main/java/com/streamaml/features/JobConfig.java"
    ).read_text()
    known = set(re.findall(r'"([a-z-]+)"', re.search(r"Set\.of\((.*?)\);", java, re.S).group(1)))  # type: ignore[union-attr]
    emitted = set(
        _as_dict(
            _args(
                bounded=True,
                topic_prefix="p.",
                output_prefix="o.",
                ooo_ms=1,
                parallelism=1,
                idleness_ms=1,
            )
        )
    )
    assert emitted <= known, f"{sorted(emitted - known)} are not accepted by JobConfig.java"
    assert {"bootstrap", "registry", "run-id", "mode"} <= known


# --- submitting ----------------------------------------------------------------------------------


def test_the_submit_command_runs_flink_inside_the_jobmanager_container() -> None:
    cmd = run_command(["--mode", "eos"])
    assert cmd[:4] == ["docker", "exec", flink_job.JM, "flink"]
    assert cmd[4:7] == ["run", "-d", "-c"]
    assert cmd[7] == "com.streamaml.features.FeatureJob"
    assert cmd[8].startswith("/jobs/") and cmd[8].endswith(".jar")
    assert cmd[9:] == ["--mode", "eos"]


def test_the_jar_name_in_the_container_matches_the_pom() -> None:
    pom = (ROOT / "stream/flink-features/pom.xml").read_text()
    version = re.search(
        r"<artifactId>flink-features</artifactId>\s*<version>([^<]+)</version>", pom
    )
    assert version is not None
    assert flink_job.JAR_NAME == f"flink-features-{version.group(1)}.jar"


@pytest.mark.parametrize(
    "output",
    [
        f"Job has been submitted with JobID {JOB_ID}\n",
        f"INFO ...\nJob has been submitted with JobID {JOB_ID}",
    ],
)
def test_the_job_id_is_read_from_the_submit_output(output: str) -> None:
    assert parse_job_id(output) == JOB_ID


def test_no_job_id_in_the_output_is_an_error() -> None:
    with pytest.raises(RuntimeError, match="JobID"):
        parse_job_id("The program finished with the following exception: ...")


class FakeCluster:
    """A REST reader and a command runner that remember what they were asked."""

    def __init__(self, jobs: list[dict[str, Any]] | None = None) -> None:
        self.jobs = jobs or []
        self.commands: list[list[str]] = []
        self.details: dict[str, dict[str, Any]] = {}

    def rest(self, path: str) -> Any:
        if path == "/jobs/overview":
            return {"jobs": self.jobs}
        job = path.removeprefix("/jobs/").split("/")[0]
        if path.endswith("/exceptions"):
            return self.details.get(job, {}).get(
                "exceptions", {"exceptionHistory": {"entries": []}}
            )
        return self.details.get(
            job, {"state": next(j["state"] for j in self.jobs if j["jid"] == job)}
        )

    def run(self, cmd: list[str]) -> str:
        self.commands.append(cmd)
        if "run" in cmd:
            return f"Job has been submitted with JobID {JOB_ID}"
        return (
            "Suspending job ... Savepoint completed. Path: file:/flink-checkpoints/savepoints/sp-1"
        )


def _job(jid: str, state: str, name: str = "aml-features-r0") -> dict[str, Any]:
    return {"jid": jid, "name": name, "state": state}


def test_deploy_submits_and_returns_the_job_id(tmp_path: Path) -> None:
    jar = tmp_path / flink_job.JAR_NAME
    jar.write_bytes(b"x")
    cluster = FakeCluster()
    job_id = deploy(["--run-id", "r1"], rest=cluster.rest, run=cluster.run, jar=jar)
    assert job_id == JOB_ID
    submitted = [c for c in cluster.commands if c[4:5] == ["run"]]
    assert len(submitted) == 1  # after one `test -f` that the jar is visible in the container


def test_deploy_explains_a_jar_the_container_cannot_see(tmp_path: Path) -> None:
    # `mvn clean` deletes target/ and the bind mount of the old directory can go stale
    jar = tmp_path / flink_job.JAR_NAME
    jar.write_bytes(b"x")
    cluster = FakeCluster()

    def run(cmd: list[str]) -> str:
        if "test" in cmd:
            raise RuntimeError("exit 1")
        return cluster.run(cmd)

    with pytest.raises(RuntimeError, match="force-recreate"):
        deploy([], rest=cluster.rest, run=run, jar=jar)


def test_deploy_refuses_when_the_jar_is_not_built(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="make flink-build"):
        deploy([], rest=FakeCluster().rest, run=FakeCluster().run, jar=tmp_path / "missing.jar")


@pytest.mark.parametrize("state", ["RUNNING", "RESTARTING", "CREATED"])
def test_deploy_refuses_a_second_feature_job(tmp_path: Path, state: str) -> None:
    jar = tmp_path / flink_job.JAR_NAME
    jar.write_bytes(b"x")
    cluster = FakeCluster([_job(OTHER_ID, state)])
    with pytest.raises(RuntimeError, match="make flink-stop"):
        deploy([], rest=cluster.rest, run=cluster.run, jar=jar)
    assert cluster.commands == []


def test_deploy_ignores_finished_failed_and_foreign_jobs(tmp_path: Path) -> None:
    jar = tmp_path / flink_job.JAR_NAME
    jar.write_bytes(b"x")
    cluster = FakeCluster(
        [
            _job(OTHER_ID, "FINISHED"),
            _job("c" * 32, "FAILED"),
            _job("d" * 32, "RUNNING", name="some-other-job"),
        ]
    )
    assert deploy([], rest=cluster.rest, run=cluster.run, jar=jar) == JOB_ID


# --- waiting -------------------------------------------------------------------------------------


def test_wait_returns_when_a_bounded_job_finishes() -> None:
    states = iter(["RUNNING", "RUNNING", "FINISHED"])
    cluster = FakeCluster()
    cluster.rest = lambda path: {"state": next(states)}  # type: ignore[method-assign]
    assert (
        wait_finished(JOB_ID, timeout_s=5, poll_s=0, rest=cluster.rest, sleep=lambda _s: None)
        == "FINISHED"
    )


def test_wait_raises_with_the_root_exception_when_the_job_fails() -> None:
    cluster = FakeCluster()

    def rest(path: str) -> Any:
        if path.endswith("/exceptions"):
            return {
                "exceptionHistory": {
                    "entries": [
                        {
                            "exceptionName": "UnsupportedOperationException",
                            "stacktrace": "TODO(human)",
                        }
                    ]
                }
            }
        return {"state": "FAILED"}

    with pytest.raises(JobFailed, match="TODO\\(human\\)"):
        wait_finished(JOB_ID, timeout_s=5, poll_s=0, rest=rest, sleep=lambda _s: None)
    assert cluster.commands == []


def test_wait_times_out_and_says_what_state_it_was_in() -> None:
    clock = iter(range(0, 1000, 10))
    with pytest.raises(TimeoutError, match="RUNNING"):
        wait_finished(
            JOB_ID,
            timeout_s=25,
            poll_s=0,
            rest=lambda _p: {"state": "RUNNING"},
            sleep=lambda _s: None,
            now=lambda: next(clock),
        )


# --- stopping ------------------------------------------------------------------------------------


def test_stop_drains_with_a_savepoint() -> None:
    cluster = FakeCluster([_job(JOB_ID, "RUNNING")])
    stopped = stop(rest=cluster.rest, run=cluster.run)
    assert stopped == [JOB_ID]
    cmd = cluster.commands[0]
    assert cmd[:5] == ["docker", "exec", flink_job.JM, "flink", "stop"]
    assert "--drain" in cmd
    assert cmd[cmd.index("--savepointPath") + 1].startswith("file:///flink-checkpoints/savepoints")
    assert f"-Dclient.timeout={flink_job.STOP_CLIENT_TIMEOUT}" in cmd  # a drain of big state > 60 s
    assert cmd[-1] == JOB_ID


def test_stop_with_nothing_running_does_nothing() -> None:
    cluster = FakeCluster([_job(OTHER_ID, "FINISHED")])
    assert stop(rest=cluster.rest, run=cluster.run) == []
    assert cluster.commands == []


def test_stop_leaves_foreign_jobs_alone() -> None:
    cluster = FakeCluster([_job(OTHER_ID, "RUNNING", name="someone-elses-job")])
    assert stop(rest=cluster.rest, run=cluster.run) == []


# --- metrics (the counters the operators register) ---------------------------------------------


class FakeMetrics:
    """REST of a running job, shaped like Flink 1.20.5 (checked on a live job, 2026-11-24).

    `/vertices/<v>/metrics` lists one id per subtask WITH a `<subtask>.` prefix; `/subtasks/metrics`
    lists the ids WITHOUT it and aggregates across subtasks; asked for a prefixed id it returns [].
    """

    def __init__(self, sums: dict[str, int]) -> None:
        self.sums = sums  # metric id (no subtask prefix) -> sum over subtasks
        self.vertices = {
            "v1": ["account-features.late_legs", "numRecordsIn"],
            "v2": ["join-halves.orphan_halves", "dedupe-by-tx-id.duplicates_dropped"],
        }

    def rest(self, path: str) -> Any:
        if path == f"/jobs/{JOB_ID}":
            return {"vertices": [{"id": "v1", "name": "x"}, {"id": "v2", "name": "y"}]}
        for vertex, ids in self.vertices.items():
            base = f"/jobs/{JOB_ID}/vertices/{vertex}"
            if path == f"{base}/metrics":
                return [{"id": f"{i}.{m}"} for m in ids for i in range(2)]
            if path == f"{base}/subtasks/metrics":
                return [{"id": m} for m in ids]
            if path.startswith(f"{base}/subtasks/metrics?get="):
                mid = path.split("get=")[1].split("&")[0].replace("%2E", ".")
                return [{"id": mid, "sum": self.sums[mid]}] if mid in ids else []
        raise AssertionError(path)


def test_metric_sums_finds_the_operator_counters_by_suffix() -> None:
    fake = FakeMetrics(
        {
            "account-features.late_legs": 3,
            "join-halves.orphan_halves": 0,
            "dedupe-by-tx-id.duplicates_dropped": 12,
        }
    )
    got = flink_job.metric_sums(
        JOB_ID, ("late_legs", "orphan_halves", "duplicates_dropped"), fake.rest
    )
    assert got == {"late_legs": 3, "orphan_halves": 0, "duplicates_dropped": 12}


def test_a_subtask_prefixed_id_is_answered_with_nothing_so_the_reader_must_not_use_one() -> None:
    fake = FakeMetrics({"account-features.late_legs": 3})
    assert (
        fake.rest(
            f"/jobs/{JOB_ID}/vertices/v1/subtasks/metrics?get=0.account-features.late_legs&agg=sum"
        )
        == []
    )


def test_a_counter_the_job_does_not_expose_is_none_not_zero() -> None:
    fake = FakeMetrics({"account-features.late_legs": 1})
    got = flink_job.metric_sums(JOB_ID, ("late_legs", "nonexistent"), fake.rest)
    assert got["late_legs"] == 1 and got["nonexistent"] is None


def test_the_poller_keeps_the_largest_value_it_saw() -> None:
    values = iter([{"late_legs": 0}, {"late_legs": 5}, {"late_legs": None}, {"late_legs": 2}])
    poller = flink_job.MetricsPoller(JOB_ID, ("late_legs",), fetch=lambda *_: next(values))
    for _ in range(4):
        poller.step()
    assert poller.best == {"late_legs": 5}
    assert poller.samples == 4 and poller.readable == 3


def test_a_poller_that_never_read_anything_says_so() -> None:
    poller = flink_job.MetricsPoller(JOB_ID, ("late_legs",), fetch=lambda *_: {"late_legs": None})
    poller.step()
    assert poller.best == {"late_legs": None} and poller.readable == 0


# --- TaskManager re-registration and checkpoint counts ---------------------------------------


def test_a_new_taskmanager_id_ends_the_wait_but_the_old_one_does_not() -> None:
    clock = iter(float(i) for i in range(100))
    seen = iter(
        [
            {"taskmanagers": [{"id": "old"}]},
            {"taskmanagers": [{"id": "old"}]},
            {"taskmanagers": [{"id": "old"}, {"id": "new"}]},
        ]
    )
    waited = flink_job.wait_new_taskmanager(
        {"old"},
        timeout_s=50,
        rest=lambda _p: next(seen),
        sleep=lambda _s: None,
        now=lambda: next(clock),
    )
    assert waited is not None and waited >= 2


def test_waiting_for_a_taskmanager_times_out_with_none() -> None:
    clock = iter(float(i) for i in range(1000))
    waited = flink_job.wait_new_taskmanager(
        {"old"}, timeout_s=5, rest=lambda _p: {"taskmanagers": [{"id": "old"}]},
        sleep=lambda _s: None, now=lambda: next(clock),
    )  # fmt: skip
    assert waited is None


def test_an_unreachable_jobmanager_counts_as_no_taskmanagers() -> None:
    def broken(_p: str) -> Any:
        raise OSError("connection refused")

    assert flink_job.taskmanager_ids(broken) == set()


def test_checkpoint_counts_are_read_or_none() -> None:
    ok = flink_job.checkpoint_counts(
        JOB_ID,
        lambda _p: {
            "counts": {"completed": 9, "failed": 1, "restored": 1, "total": 10, "in_progress": 0}
        },
    )
    assert ok == {"completed": 9, "failed": 1, "restored": 1, "total": 10}

    def broken(_p: str) -> Any:
        raise OSError("gone")

    assert flink_job.checkpoint_counts(JOB_ID, broken) is None
