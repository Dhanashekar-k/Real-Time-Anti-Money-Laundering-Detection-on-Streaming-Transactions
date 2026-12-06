"""Put the app's Claude key into the cluster as a Kubernetes Secret (M14): `make cloud-llm-secret`
(EKS) and `make kind-llm-secret` (the local kind cluster).

    AML_ANTHROPIC_API_KEY=... python -m ops.llm_secret --target eks|kind

The key goes from this process's environment to the cluster and nowhere else:

  * it is read from `AML_ANTHROPIC_API_KEY` (the app's variable, CLAUDE.md rule 6; the
    case-draft worker reads the same name) and never from a file;
  * it is sent to `kubectl` on STDIN, as a Secret manifest in `stringData`. It is not in kubectl's
    arguments (they are visible in `ps`), not in a manifest file or a temporary file, and not in the
    environment of the child;
  * `kubectl apply --server-side`, so the key is not copied into a `last-applied-configuration`
    annotation, which client-side apply would write next to the object;
  * nothing here logs it, and anything kubectl prints is scrubbed of it before it is shown.

The Secret is `anthropic-api-key` in namespace `aml`, key `AML_ANTHROPIC_API_KEY`, which is what
`infra/helm/apps` (`agent.keySecret`) mounts. The worker's Pod cannot start without it. The draft
budget of $0.50 per session is the chart's (`agent.maxUsd`), counted from the database, not here.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
VARIABLE = "AML_ANTHROPIC_API_KEY"
SECRET_NAME = "anthropic-api-key"
NAMESPACE = "aml"
FIELD_MANAGER = "aml-llm-secret"
KUBECONFIGS = {
    "eks": ROOT / "var" / "kube" / "scale.config",
    "kind": ROOT / "var" / "kube" / "kind.config",
}


class SecretError(RuntimeError):
    """The key is missing or malformed, or the cluster refused. The message never holds the key."""


# --- pure parts (unit-tested) ---------------------------------------------------------------------


def key_from_env(environ: Mapping[str, str] | None = None) -> str:
    """The key, or SecretError. A key with whitespace or a control character is refused (a pasted
    line break would be sent as part of the value and fail later, far from the cause)."""
    key = (os.environ if environ is None else environ).get(VARIABLE, "")
    if not key:
        raise SecretError(f"{VARIABLE} is not set in this shell: export it, then run this again")
    if any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in key):
        raise SecretError(f"{VARIABLE} holds whitespace or a control character: not sending it")
    return key


def secret_manifest(key: str) -> str:
    """The Secret as JSON text, for stdin. `stringData` keeps it plain (no base64 step)."""
    return json.dumps(
        {
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": {
                "name": SECRET_NAME,
                "namespace": NAMESPACE,
                "labels": {"app.kubernetes.io/part-of": "stream-aml"},
            },
            "type": "Opaque",
            "stringData": {VARIABLE: key},
        }
    )


def apply_command(kubeconfig: Path) -> list[str]:
    """kubectl's arguments: no key in them, none can be added by the caller."""
    return [
        "kubectl", "--kubeconfig", str(kubeconfig), "apply", "--server-side",
        "--force-conflicts", "--field-manager", FIELD_MANAGER, "-f", "-", "-o", "name",
    ]  # fmt: skip


def scrub(text: str, key: str) -> str:
    """`text` with every occurrence of the key removed."""
    return text.replace(key, "<key>") if key else text


# --- thin IO --------------------------------------------------------------------------------------


def create_secret(
    target: str,
    *,
    environ: Mapping[str, str] | None = None,
    run: Callable[..., Any] = subprocess.run,
    kubeconfigs: Mapping[str, Path] = KUBECONFIGS,
    guard: Callable[[], None] | None = None,
) -> str:
    """Apply the Secret to `target`'s cluster. Returns kubectl's one-line answer (scrubbed)."""
    if target not in kubeconfigs:
        raise SecretError(f"target must be one of {sorted(kubeconfigs)}, got {target!r}")
    key = key_from_env(environ)
    kubeconfig = kubeconfigs[target]
    if not kubeconfig.is_file():
        raise SecretError(
            f"{kubeconfig} does not exist: the cluster is not up (cloud-deploy / kind-rehearsal)"
        )
    if guard is not None:
        guard()
    source = os.environ if environ is None else environ
    child_env = {k: v for k, v in source.items() if k != VARIABLE}  # kubectl never sees the key
    done = run(
        apply_command(kubeconfig),
        input=secret_manifest(key),
        env=child_env,
        capture_output=True,
        text=True,
        check=False,
    )
    if done.returncode != 0:
        raise SecretError(
            f"kubectl apply failed (exit {done.returncode}): "
            + (scrub(done.stderr or "", key).strip() or "no message")
        )
    return scrub(done.stdout or "", key).strip()


def _kind_guard() -> None:
    from ops import kind_rehearsal

    try:
        kind_rehearsal.guard_cluster()
    except kind_rehearsal.RehearsalError as exc:
        raise SecretError(str(exc)) from exc


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--target", required=True, choices=sorted(KUBECONFIGS))
    args = p.parse_args(argv)
    try:
        answer = create_secret(args.target, guard=_kind_guard if args.target == "kind" else None)
    except SecretError as exc:
        print(f"NOT DONE: {exc}", file=sys.stderr)
        return 1
    print(
        f"{answer or SECRET_NAME} applied to {args.target} (namespace {NAMESPACE}, key {VARIABLE})"
    )
    print("the draft worker starts by itself once the Secret exists; its budget is the chart's")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
