"""Move the serving alias for a held pass WITHOUT the scorer's swap guard (M07, D72).

    uv run python -m ops.m07_move_without_guard --run-dir RUN_DIR --reason "why, and who said so"

`ml.promote --move-held` refuses while the guard is unwritten, and that stays so. This is the
owner's override for one demonstration, kept apart so that nothing takes it by accident. The guard
exists because a running scorer would swap to a model with no thresholds and stop the alert service
(D59), so this refuses while either app is running. Every other rule of a held move still applies
(`ml.promote.move_held`). The verdict record and the registry both say the guard was missing.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from batch.spark import common
from ml import promote, registry
from ops import apps

MODULES = {"scorer": "services.scorer.main", "alerts": "services.alerts.main"}


def running_apps() -> list[str]:
    """The apps that are alive: started by `make apps`, or by hand."""
    found = []
    for name, module in MODULES.items():
        pid = apps.read_pid(name)
        by_pid = bool(pid and apps.alive(pid))
        by_name = subprocess.run(["pgrep", "-f", module], capture_output=True).returncode == 0
        if by_pid or by_name:
            found.append(name)
    return found


def move_without_guard(
    client: Any,
    doc: dict[str, Any],
    *,
    serving: str,
    guard_written: bool,
    running: Sequence[str],
    reason: str,
) -> dict[str, Any]:
    if guard_written:
        raise RuntimeError("the swap guard is written: use `ml.promote --move-held`")
    if not reason.strip():
        raise RuntimeError("a reason is required: it is recorded with the verdict")
    if running:
        raise RuntimeError(f"stop the apps first, still running: {', '.join(running)}")
    # guard_written=True here skips only that one refusal; the record below says what was true
    moved = promote.move_held(client, doc, serving=serving, guard_written=True)
    version = str(doc["challenger"]["model_version"])
    client.set_model_version_tag(registry.MODEL_NAME, version, "moved_without_swap_guard", reason)
    return {
        **moved,
        "moved_without_swap_guard": {
            "reason": reason,
            "swap_guard_written": False,
            "apps_running": [],
        },
    }


def main(argv: list[str] | None = None) -> int:
    import mlflow
    from mlflow import MlflowClient

    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--run-dir", required=True, type=Path)
    p.add_argument("--reason", required=True)
    args = p.parse_args(argv)
    mlflow.set_tracking_uri(os.environ.get("MLFLOW_TRACKING_URI", "http://localhost:5001"))
    client = MlflowClient()
    path = args.run_dir / "gate.json"
    before = registry.serving_version(client)
    doc = move_without_guard(
        client, json.loads(path.read_text()), serving=before,
        guard_written=promote.swap_guard_written(), running=running_apps(), reason=args.reason,
    )  # fmt: skip
    doc["moved_without_swap_guard"]["git"] = common.provenance()
    common.write_json(path, doc)
    print(json.dumps({"serving_before": before, "serving_after": registry.serving_version(client)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
