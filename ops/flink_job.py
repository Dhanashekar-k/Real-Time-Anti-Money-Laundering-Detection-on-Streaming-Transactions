"""Submit, wait for and stop the Flink feature job on the compose cluster (M04).

    uv run python -m ops.flink_job deploy --mode eos --ckpt 5s --bounded --topic-prefix it1.
    uv run python -m ops.flink_job wait --timeout 1800
    uv run python -m ops.flink_job stop

`make flink-deploy MODE=eos|alo CKPT=5s [BOUNDED=1 PREFIX= OUT_PREFIX= IDLE= OOO= RUN=]` and
`make flink-stop` call this. The job runs inside the JobManager container (`docker exec ... flink
run -d`): the jar is built on the host by `make flink-build` and mounted read-only at /jobs.

The two ways to run the job (D18):
- CORRECTNESS runs (parity, restart): fill the input topic first, wait for the connectors to drain,
  THEN deploy with `--bounded`: the source stops at the topic's latest offsets as they are when the
  job starts, every source subtask ends with a MAX watermark, and idleness is off (0), so sparse
  tail days are flushed instead of dropped as late. The job finishes by itself: `wait`, no `stop`.
- REAL-TIME runs: unbounded, idleness on (10 s of wall clock unless `--idleness-ms`), stopped with
  `stop` (a savepoint and `--drain`, which sends the MAX watermark and flushes the buffers).

The command runner and the REST reader are parameters, so tests need neither Docker nor Flink.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import time
import urllib.request
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
JM = "stream-aml-flink-jobmanager-1"
FLINK_REST = "http://127.0.0.1:8081"
JAR_NAME = "flink-features-0.1.0.jar"  # = artifactId-version of stream/flink-features/pom.xml
JAR_ON_HOST = ROOT / "stream" / "flink-features" / "target" / JAR_NAME
JAR_IN_CONTAINER = f"/jobs/{JAR_NAME}"
MAIN_CLASS = "com.streamaml.features.FeatureJob"
JOB_NAME_PREFIX = "aml-features-"  # FeatureJob executes as "aml-features-<run-id>"
SAVEPOINT_DIR = "file:///flink-checkpoints/savepoints"
INTERNAL_BROKERS = "redpanda:9092"  # as the Flink containers see Redpanda
INTERNAL_REGISTRY = "http://redpanda:8081"
REALTIME_IDLENESS_MS = 10_000  # D18: the real-time default; correctness runs use 0
LIVE_STATES = {"CREATED", "RUNNING", "RESTARTING", "RECONCILING", "INITIALIZING"}

Rest = Callable[[str], Any]
Run = Callable[[list[str]], str]


class JobFailed(RuntimeError):
    """The job ended FAILED or CANCELED; the message carries the first exception Flink recorded."""


def parse_interval_ms(text: str) -> int:
    """`5s` -> 5000, `500ms` -> 500, `1m` -> 60000. Positive whole numbers only."""
    match = re.fullmatch(r"(\d+)(ms|s|m)", text.strip())
    if not match or int(match.group(1)) == 0:
        raise ValueError(f"bad checkpoint interval {text!r}: use 500ms, 5s or 1m")
    return int(match.group(1)) * {"ms": 1, "s": 1000, "m": 60_000}[match.group(2)]


def build_job_args(
    *,
    mode: str,
    checkpoint_ms: int,
    run_id: str,
    topic_prefix: str | None = None,
    output_prefix: str | None = None,
    bounded: bool = False,
    idleness_ms: int | None = None,
    ooo_ms: int | None = None,
    parallelism: int | None = None,
    bootstrap: str = INTERNAL_BROKERS,
    registry: str = INTERNAL_REGISTRY,
    checkpoint_dir: str = "file:///flink-checkpoints",
) -> list[str]:
    """The `--name value` arguments of FeatureJob (names pinned against JobConfig.java by a test).

    `idleness_ms=None` means the default for the kind of run: 0 for a bounded (correctness) run,
    10 s for an unbounded one. A bounded run with idleness on is possible (the D18 ablation) only by
    asking for it.
    """
    if mode not in ("eos", "alo"):
        raise ValueError(f"mode must be eos or alo, got {mode!r}")
    if idleness_ms is None:
        idleness_ms = 0 if bounded else REALTIME_IDLENESS_MS
    args = {
        "bootstrap": bootstrap,
        "registry": registry,
        "mode": mode,
        "checkpoint-ms": str(checkpoint_ms),
        "checkpoint-dir": checkpoint_dir,
        "bounded": "true" if bounded else "false",
        "idleness-ms": str(idleness_ms),
        "run-id": run_id,
    }
    if topic_prefix:
        args["topic-prefix"] = topic_prefix
    if output_prefix:
        args["output-prefix"] = output_prefix
    if ooo_ms is not None:
        args["ooo-ms"] = str(ooo_ms)
    if parallelism is not None:
        args["parallelism"] = str(parallelism)
    return [part for name, value in args.items() for part in (f"--{name}", value)]


def run_command(job_args: Sequence[str]) -> list[str]:
    return [
        "docker", "exec", JM, "flink", "run", "-d", "-c", MAIN_CLASS, JAR_IN_CONTAINER, *job_args,
    ]  # fmt: skip


def parse_job_id(output: str) -> str:
    match = re.search(r"JobID ([0-9a-f]{32})", output)
    if not match:
        raise RuntimeError(f"no JobID in the flink run output: {output[-600:]}")
    return match.group(1)


def _rest(path: str) -> Any:
    import json

    with urllib.request.urlopen(FLINK_REST + path, timeout=10) as resp:  # noqa: S310 - local URL
        return json.loads(resp.read())


def _run(cmd: list[str]) -> str:
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=600, check=False)
    if out.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd[:6])} ... -> {out.returncode}: {out.stderr[-1500:]}")
    return out.stdout + out.stderr


def feature_jobs(rest: Rest = _rest, states: set[str] | None = None) -> list[dict[str, Any]]:
    """The feature jobs on the cluster (by name), optionally only those in `states`."""
    jobs = [j for j in rest("/jobs/overview")["jobs"] if j["name"].startswith(JOB_NAME_PREFIX)]
    return [j for j in jobs if states is None or j["state"] in states]


def deploy(
    job_args: Sequence[str],
    rest: Rest = _rest,
    run: Run = _run,
    jar: Path = JAR_ON_HOST,
) -> str:
    """Submit the job; returns its id. Refuses if the jar is not built or a feature job is live."""
    if not jar.exists():
        raise FileNotFoundError(f"{jar} does not exist: run `make flink-build` first")
    live = feature_jobs(rest, LIVE_STATES)
    if live:
        names = ", ".join(f"{j['name']} ({j['state']})" for j in live)
        raise RuntimeError(f"a feature job is already live: {names}; run `make flink-stop` first")
    try:
        run(["docker", "exec", JM, "test", "-f", JAR_IN_CONTAINER])
    except RuntimeError:
        raise RuntimeError(
            f"the jar exists on the host but {JAR_IN_CONTAINER} is not visible in the JobManager "
            "container (a `mvn clean` can leave the bind mount of target/ stale): recreate it with "
            "`docker compose -f infra/compose/docker-compose.yml --profile stream up -d "
            "--force-recreate flink-jobmanager`"
        ) from None
    return parse_job_id(run(run_command(job_args)))


def _first_exception(job_id: str, rest: Rest) -> str:
    try:
        entries = rest(f"/jobs/{job_id}/exceptions")["exceptionHistory"]["entries"]
    except Exception as exc:  # noqa: BLE001 - the state is the news; the reason is a bonus
        return f"(exceptions unreadable: {exc})"
    if not entries:
        return "(no exception recorded)"
    first = entries[-1]  # the history is newest first; the oldest is the root cause
    return f"{first.get('exceptionName')}: {(first.get('stacktrace') or '')[:500]}"


def wait_finished(
    job_id: str,
    timeout_s: float,
    poll_s: float = 2.0,
    rest: Rest = _rest,
    sleep: Callable[[float], None] = time.sleep,
    now: Callable[[], float] = time.monotonic,
) -> str:
    """Wait for a bounded job to finish. Returns "FINISHED"; raises JobFailed or TimeoutError."""
    start = now()
    state = "UNKNOWN"
    while now() - start < timeout_s:
        state = rest(f"/jobs/{job_id}")["state"]
        if state == "FINISHED":
            return state
        if state in ("FAILED", "CANCELED"):
            raise JobFailed(f"job {job_id} {state}: {_first_exception(job_id, rest)}")
        sleep(poll_s)
    raise TimeoutError(f"job {job_id} was still {state} after {timeout_s:.0f} s")


def stop(rest: Rest = _rest, run: Run = _run, savepoint_dir: str = SAVEPOINT_DIR) -> list[str]:
    """Stop every live feature job with a savepoint and `--drain`; returns the ids stopped."""
    stopped = []
    for job in feature_jobs(rest, LIVE_STATES):
        cmd = [
            "docker", "exec", JM, "flink", "stop", "--drain", "--savepointPath", savepoint_dir,
            job["jid"],
        ]  # fmt: skip
        run(cmd)
        stopped.append(job["jid"])
    return stopped


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("deploy", help="submit the job")
    d.add_argument("--mode", required=True, choices=["eos", "alo"])
    d.add_argument("--ckpt", default="5s", help="checkpoint interval: 500ms, 5s, 1m")
    d.add_argument("--run-id", default=time.strftime("%Y%m%dT%H%M%S"))
    d.add_argument("--topic-prefix")
    d.add_argument("--output-prefix")
    d.add_argument("--bounded", action="store_true", help="stop at the latest offsets (parity)")
    d.add_argument("--idleness-ms", type=int, help="default: 0 if bounded, 10000 otherwise")
    d.add_argument("--ooo-ms", type=int)
    d.add_argument("--parallelism", type=int)
    w = sub.add_parser("wait", help="wait for a bounded job to finish")
    w.add_argument("--job-id")
    w.add_argument("--timeout", type=float, default=1800.0)
    sub.add_parser("stop", help="stop with a savepoint and --drain")
    sub.add_parser("status", help="list the feature jobs")
    args = parser.parse_args(argv)

    if args.cmd == "deploy":
        job_args = build_job_args(
            mode=args.mode,
            checkpoint_ms=parse_interval_ms(args.ckpt),
            run_id=args.run_id,
            topic_prefix=args.topic_prefix,
            output_prefix=args.output_prefix,
            bounded=args.bounded,
            idleness_ms=args.idleness_ms,
            ooo_ms=args.ooo_ms,
            parallelism=args.parallelism,
        )
        print(deploy(job_args))
    elif args.cmd == "wait":
        job_id = args.job_id
        if not job_id:
            jobs = feature_jobs()
            if len(jobs) != 1:
                parser.error(f"give --job-id: {len(jobs)} feature jobs on the cluster")
            job_id = jobs[0]["jid"]
        print(wait_finished(job_id, args.timeout))
    elif args.cmd == "stop":
        stopped = stop()
        print("stopped: " + (", ".join(stopped) if stopped else "nothing was running"))
    else:
        for job in feature_jobs():
            print(job["jid"], job["state"], job["name"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
