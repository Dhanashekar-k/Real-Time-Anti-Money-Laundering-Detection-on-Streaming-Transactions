"""Clean-clone pre-check of `make demo` (M11 step 5): a fresh clone in /tmp, its own docker volumes.

    uv run python -m ops.demo_precheck [--down-main] [--keep]

What "clean" means here, and what it does not:
  * a fresh `git clone` of the current HEAD into /tmp/aml_demo_check (no var/, no .venv, no
    node_modules, no results beyond what is committed);
  * a new docker compose project (COMPOSE_PROJECT_NAME=aml-demo-check), so its Postgres, Redpanda
    and MLflow volumes start empty and the working stack's volumes are never touched. The host
    ports are the same, so the working stack must be DOWN (`--down-main` runs `make down` on the
    checkout; it never deletes a volume);
  * a new data root /tmp/aml_demo_data whose `raw/` links to the HI-Small files (the dataset itself
    is the user's download and is not re-fetched), so the Iceberg warehouse is built from scratch.
It does NOT clear the machine's caches: docker images, the uv, maven and npm caches stay warm, so a
first run on a new machine pulls them and takes longer. `demo_timing.json` says so.
The timing file is copied to results/M11/demo_timing.json of the checkout it ran from.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CLONE = Path("/tmp/aml_demo_check")
DATA = Path("/tmp/aml_demo_data")
PROJECT = "aml-demo-check"  # `--project` picks another (new volumes) for the next run
RAW = ("HI-Small_Trans.csv", "HI-Small_Patterns.txt")


def run(cmd: Sequence[str], **kw: object) -> int:
    print("$", " ".join(cmd), flush=True)
    return subprocess.run(list(cmd), **kw).returncode  # type: ignore[arg-type]


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--down-main", action="store_true", help="`make down` the working stack first")
    p.add_argument("--keep", action="store_true", help="leave the stack and the clone up")
    p.add_argument("--project", default=PROJECT, help="compose project name = new, empty volumes")
    p.add_argument("--reuse", action="store_true", help="re-use the existing clone (git pull)")
    args = p.parse_args(argv)

    if args.down_main:
        run(["make", "apps-stop"], cwd=ROOT)
        if run(["make", "down"], cwd=ROOT):
            return 1
    project = args.project
    sha = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True
    ).stdout.strip()
    if subprocess.run(
        ["git", "status", "--porcelain"], cwd=ROOT, capture_output=True, text=True
    ).stdout.strip():
        print(
            "the checkout has uncommitted changes: commit them, the clone sees only HEAD",
            file=sys.stderr,
        )
        return 2

    if CLONE.exists() and not args.reuse:
        shutil.rmtree(CLONE)  # a throwaway clone of ours, nothing else
    if not CLONE.exists():
        if run(["git", "clone", "--no-hardlinks", "--quiet", str(ROOT), str(CLONE)]):
            return 1
    else:
        run(["git", "fetch", "--quiet", str(ROOT), "HEAD"], cwd=CLONE)
    if run(["git", "checkout", "--quiet", "--detach", sha], cwd=CLONE):
        return 1

    src = Path(os.environ.get("AML_DATA_ROOT", "/Volumes/Shekar_ssd/project_2")) / "raw"
    if DATA.exists() and not args.reuse:
        shutil.rmtree(DATA)
    (DATA / "raw").mkdir(parents=True, exist_ok=True)
    for name in RAW:
        link = DATA / "raw" / name
        if not link.exists():
            link.symlink_to(src / name)

    env = {
        **os.environ,
        "COMPOSE_PROJECT_NAME": project,
        "AML_DATA_ROOT": str(DATA),
    }
    note = (
        f"clean clone of {sha[:10]} in {CLONE}; compose project {project} (new volumes); data root "
        f"{DATA} (raw linked, warehouse built from scratch); docker images and the uv, maven and "
        "npm caches were WARM, so a first run on a new machine downloads more and is slower"
    )
    t0 = time.monotonic()
    run(["uv", "sync", "--frozen"], cwd=CLONE, env=env)  # `uv run` would do this unseen, untimed
    uv_sync_s = round(time.monotonic() - t0, 1)
    rc = run(
        ["make", "demo", "NO_SERVE=1"],
        cwd=CLONE,
        env={**env, "DEMO_NOTE": note},
    )
    timing = CLONE / "results" / "M11" / "demo_timing.json"
    if timing.is_file():
        doc = json.loads(timing.read_text())
        doc["uv_sync_fresh_venv_seconds_before_the_timer"] = uv_sync_s
        timing.write_text(json.dumps(doc, indent=2) + "\n")
        dest = ROOT / "results" / "M11" / "demo_timing.json"
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(timing, dest)
        print(f"timing -> {dest}")
    if not args.keep:
        run(["make", "demo-stop"], cwd=CLONE, env=env)
        run(
            ["docker", "compose", "-p", project, "-f", "infra/compose/docker-compose.yml",
             "--profile", "core", "--profile", "stream", "--profile", "ml", "down"],
            cwd=CLONE, env={**env, "AML_ROOT": str(CLONE)},
        )  # fmt: skip
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
