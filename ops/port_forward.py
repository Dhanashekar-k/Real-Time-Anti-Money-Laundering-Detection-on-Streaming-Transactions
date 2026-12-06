"""Reach the ClusterIP services of the system from this machine (M14): `make cloud-port-forward`
(the EKS cluster) and `make kind-port-forward` (the local kind cluster).

    python -m ops.port_forward --target eks|kind [--only ui,api,grafana,flink]

Nothing in the charts is exposed (CLAUDE.md rule 5: no LoadBalancer or NodePort): every service is a
ClusterIP and this is the way in. It runs one `kubectl port-forward` per service, bound to
127.0.0.1, and stops them all when it is interrupted.

    ui       http://127.0.0.1:18080/?mode=assisted   the review UI (nginx; /api/ goes to the API)
    api      http://127.0.0.1:18000/docs             the review API (FastAPI)
    grafana  http://127.0.0.1:13000                  Grafana (user admin; the password is the Secret
                                                     monitoring-grafana, the command is printed)
    flink    http://127.0.0.1:18082                  the Flink web UI (the job's REST service)

The local ports differ from the local compose stack's (3000, 8000, 8081, 5173, and 18081 for its
schema registry) so both can run. The Flink UI was on 18081 until D105, which is the compose schema
registry's port; tests/unit/test_port_forward.py now reads the compose file for every host port.
"""

from __future__ import annotations

import argparse
import signal
import subprocess
import sys
import time
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
KUBECONFIGS = {
    "eks": ROOT / "var" / "kube" / "scale.config",
    "kind": ROOT / "var" / "kube" / "kind.config",
}
HOST = "127.0.0.1"


@dataclass(frozen=True)
class Forward:
    name: str
    namespace: str
    service: str
    local_port: int
    remote_port: int
    path: str  # a URL path that answers when the service is up
    note: str = ""


FORWARDS = (
    Forward("ui", "aml", "ui", 18080, 80, "/healthz", "open /?mode=assisted"),
    Forward("api", "aml", "api", 18000, 8000, "/healthz", "docs at /docs"),
    # kube-prometheus-stack's Grafana: <release>-grafana, the release being `monitoring`
    Forward("grafana", "monitoring", "monitoring-grafana", 13000, 80, "/api/health"),
    # the Flink operator's REST service for FlinkDeployment `features`
    Forward("flink", "aml", "features-rest", 18082, 8081, "/overview"),
)


# not in the default set (nobody needs it to use the system), asked for by name: `--only prometheus`
OPTIONAL = (
    Forward("prometheus", "monitoring", "monitoring-kube-prometheus-prometheus", 19090, 9090,
            "/-/ready", "the query API; kind_full reads memory and targets from it"),
)  # fmt: skip


def select(only: Sequence[str] | None = None) -> list[Forward]:
    """The forwards to run: the four, or the names asked for (an unknown name is an error)."""
    if not only:
        return list(FORWARDS)
    known = {f.name: f for f in (*FORWARDS, *OPTIONAL)}
    unknown = [n for n in only if n not in known]
    if unknown:
        raise ValueError(f"unknown forward(s) {unknown}: choose from {sorted(known)}")
    return [known[n] for n in only]


def command(kubeconfig: Path, fwd: Forward, *, port_offset: int = 0) -> list[str]:
    """`kubectl port-forward` for one service, loopback only."""
    return [
        "kubectl", "--kubeconfig", str(kubeconfig), "port-forward", "--address", HOST,
        "-n", fwd.namespace, f"svc/{fwd.service}",
        f"{fwd.local_port + port_offset}:{fwd.remote_port}",
    ]  # fmt: skip


def url(fwd: Forward, *, port_offset: int = 0) -> str:
    return f"http://{HOST}:{fwd.local_port + port_offset}"


def grafana_password_command(kubeconfig: Path) -> str:
    """The command that prints Grafana's admin password. It is only printed as text: this module
    never reads the Secret."""
    return (
        f"kubectl --kubeconfig {kubeconfig} -n monitoring get secret monitoring-grafana "
        "-o jsonpath='{.data.admin-password}' | base64 -d; echo"
    )


def check_kubeconfig(target: str, kubeconfigs: dict[str, Path] = KUBECONFIGS) -> Path:
    if target not in kubeconfigs:
        raise ValueError(f"target must be one of {sorted(kubeconfigs)}, got {target!r}")
    path = kubeconfigs[target]
    if not path.is_file():
        up = "make cloud-deploy" if target == "eks" else "make kind-rehearsal STEP=up"
        raise ValueError(f"{path} does not exist: the cluster is not up ({up})")
    return path


def _answers(fwd: Forward, port_offset: int, timeout_s: float = 2.0) -> bool:
    try:
        urllib.request.urlopen(url(fwd, port_offset=port_offset) + fwd.path, timeout=timeout_s)
        return True
    except Exception:  # noqa: BLE001 - a 3xx/4xx page still means the service answers
        return False


def run(
    target: str,
    only: Sequence[str] | None = None,
    *,
    port_offset: int = 0,
    popen: Callable[..., subprocess.Popen] = subprocess.Popen,
) -> int:
    kubeconfig = check_kubeconfig(target)
    if target == "kind":
        from ops import kind_rehearsal

        try:
            kind_rehearsal.guard_cluster()  # one local cluster only, never a cloud one
        except kind_rehearsal.RehearsalError as exc:
            raise ValueError(str(exc)) from exc
    chosen = select(only)
    procs: list[tuple[Forward, subprocess.Popen]] = []
    try:
        for fwd in chosen:
            procs.append(
                (
                    fwd,
                    popen(
                        command(kubeconfig, fwd, port_offset=port_offset),
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.PIPE,
                        text=True,
                    ),
                )
            )
        time.sleep(3)
        for fwd, proc in procs:
            if proc.poll() is not None:
                err = (proc.stderr.read() if proc.stderr else "").strip()
                print(f"{fwd.name:8} NOT FORWARDED: {err or 'kubectl exited'}", file=sys.stderr)
            else:
                state = "up" if _answers(fwd, port_offset) else "forwarded (not answering yet)"
                note = f"  ({fwd.note})" if fwd.note else ""
                print(f"{fwd.name:8} {url(fwd, port_offset=port_offset)}  {state}{note}")
        if any(f.name == "grafana" for f in chosen):
            print(f"grafana password: {grafana_password_command(kubeconfig)}")
        print("Ctrl-C stops every forward.")
        signal.signal(signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
        while all(p.poll() is None for _, p in procs):
            time.sleep(1)
        dead = [f.name for f, p in procs if p.poll() is not None]
        print(f"a forward ended ({', '.join(dead)}): stopping the others", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 0
    finally:
        for _, proc in procs:
            if proc.poll() is None:
                proc.terminate()


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--target", required=True, choices=sorted(KUBECONFIGS))
    p.add_argument(
        "--only", help="comma-separated: " + ",".join(f.name for f in (*FORWARDS, *OPTIONAL))
    )
    p.add_argument("--port-offset", type=int, default=0, help="added to every local port")
    args = p.parse_args(argv)
    try:
        return run(
            args.target,
            args.only.split(",") if args.only else None,
            port_offset=args.port_offset,
        )
    except ValueError as exc:
        print(f"NOT DONE: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
