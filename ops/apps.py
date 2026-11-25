"""Start and stop the scorer and the alert service as local host processes (`make apps`).

    uv run python -m ops.apps start [--prefix P] [--dbname scratch]     # writes var/apps/*.pid
    uv run python -m ops.apps stop
    uv run python -m ops.apps status

They run as host processes like `make connector-local`; a container image with xgboost and MLflow
is an M9 item (D59). Before starting, the provenance gate runs and writes the attestation the
scorer reads (a version that fails is not served). Logs go to var/apps/<name>.log.
"""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
APPS = ROOT / "var" / "apps"
SERVICES = {
    "scorer": ["-m", "services.scorer.main", "--metrics-port", "18201"],
    "alerts": ["-m", "services.alerts.main", "--metrics-port", "18202"],
}


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except OSError:
        return False
    return True


def read_pid(name: str) -> int | None:
    f = APPS / f"{name}.pid"
    return int(f.read_text()) if f.is_file() else None


def start(extra: list[str], ds: str = "hi_small", version: str | None = None) -> int:
    APPS.mkdir(parents=True, exist_ok=True)
    for name in SERVICES:
        pid = read_pid(name)
        if pid and alive(pid):
            print(f"{name} is already running (pid {pid}): `make apps-stop` first", file=sys.stderr)
            return 1
    if version is None:
        # the scorer serves what the alias names; the gate must attest exactly that version
        import mlflow

        from ml import registry

        mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5001"))
        version = str(
            mlflow.MlflowClient()
            .get_model_version_by_alias(registry.MODEL_NAME, registry.SCORER_ALIAS)
            .version
        )
    gate = subprocess.run(
        [sys.executable, "-m", "services.common.provenance", "--ds", ds, "--version", version],
        cwd=ROOT,
    )
    if gate.returncode != 0:
        print("the provenance gate refused the model: nothing started", file=sys.stderr)
        return 1
    for name, argv in SERVICES.items():
        log = open(APPS / f"{name}.log", "ab")
        proc = subprocess.Popen(
            [sys.executable, *argv, *extra],
            cwd=ROOT, stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )  # fmt: skip
        (APPS / f"{name}.pid").write_text(str(proc.pid))
        print(f"{name}: pid {proc.pid}, log {APPS / (name + '.log')}")
    time.sleep(8)
    dead = [n for n in SERVICES if not alive(read_pid(n) or 0)]
    if dead:
        print(f"exited at start: {dead}; see var/apps/<name>.log", file=sys.stderr)
        return 1
    return 0


def stop() -> int:
    for name in SERVICES:
        pid = read_pid(name)
        if pid and alive(pid):
            os.kill(pid, signal.SIGTERM)
            for _ in range(60):  # wait, so an immediate `make apps` does not find it still alive
                if not alive(pid):
                    break
                time.sleep(0.5)
            print(f"{name}: stopped pid {pid}")
        (APPS / f"{name}.pid").unlink(missing_ok=True)
    return 0


def status() -> int:
    for name in SERVICES:
        pid = read_pid(name)
        print(f"{name}: {'running pid ' + str(pid) if pid and alive(pid) else 'not running'}")
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("command", choices=["start", "stop", "status"])
    p.add_argument("--prefix", default="")
    p.add_argument("--dbname")
    p.add_argument("--ds", default="hi_small", choices=["hi_small"])  # the scorer follows hi_small
    p.add_argument("--version")
    args = p.parse_args(argv)
    if args.command == "stop":
        return stop()
    if args.command == "status":
        return status()
    extra = (["--topic-prefix", args.prefix] if args.prefix else []) + (
        ["--dbname", args.dbname] if args.dbname else []
    )
    return start(extra, args.ds, args.version)


if __name__ == "__main__":
    sys.exit(main())
