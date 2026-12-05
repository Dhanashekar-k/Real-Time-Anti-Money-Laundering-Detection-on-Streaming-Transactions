"""`make demo`: HI-Small from a clean clone to alerts in Postgres and the review UI, timed.

    make demo                    # the stages below, in order; the UI is left running
    make demo DEMO_LLM=1         # also drafts cases with Claude (paid; capped, see below)
    make demo-stop               # stops what the demo started (API, UI, scorer, alerts, Flink job)
    uv run python -m ops.demo run [--no-serve] [--from S] [--only S] [--model train|artifact]

Stages (each one is a `make` target or a few lines here; its log is `var/demo/<stage>.log`):
  preflight   tools, ports and the HI-Small raw files are there
  bootstrap   uv sync
  flink_build make flink-build (before the stack: mvn replaces target/)
  stack       make up (Redpanda, Postgres, MLflow, Flink)
  topics      make topics, make register-schemas
  lake        make iceberg DS=hi_small (CSV -> Iceberg, patterns)
  model       train locally (features + train) or fetch the champion artifact (see --model)
  flink       make flink-deploy (the live job)
  thresholds  make seed-thresholds, make apps (scorer + alert service)
  replay      two connectors + the replayer: one test day, ASAP, then wait until alerts settle
  verify      alerts and cases are in Postgres
  ui          make api + make ui, checked with a request

Timing: `results/M11/demo_timing.json` (written by every `run`, with the git SHA). The budget is 30
minutes from a clean clone (`--budget-s 1800`); a stage that pushes the total over it is named.

Claude API: $0 by default. `DEMO_LLM=1` (with AML_ANTHROPIC_API_KEY set) drafts cases after the
replay with `services.agent.worker --enable --spend --max-usd $DEMO_LLM_USD` (default 0.50, one
worker, so the overshoot is at most one case). Drafts are otherwise off (config/agent.yaml).

The docker compose project name and the data root come from the environment (COMPOSE_PROJECT_NAME,
AML_DATA_ROOT), which is how the clean-clone pre-check keeps its volumes apart from a working
stack's. Nothing here deletes a volume.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
VAR = ROOT / "var" / "demo"
DS = "hi_small"
TEST_DAY, END_DAY = "2022-09-09", "2022-09-10"  # the first full test day; END is exclusive
BUDGET_S = 1800
API_PORT, UI_PORT = 8000, 5173
RAW_FILES = ("HI-Small_Trans.csv", "HI-Small_Patterns.txt")


class StageFailed(RuntimeError):
    pass


def data_root() -> Path:
    return Path(os.environ.get("AML_DATA_ROOT", "/Volumes/Shekar_ssd/project_2"))


def sh(cmd: Sequence[str], log: Path, *, env: dict[str, str] | None = None) -> None:
    """Run a command; its output goes to `log`; a non-zero exit raises with the log's tail."""
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("ab") as fh:
        fh.write(("$ " + " ".join(cmd) + "\n").encode())
        fh.flush()
        rc = subprocess.run(
            list(cmd),
            cwd=ROOT,
            stdout=fh,
            stderr=subprocess.STDOUT,
            env={**os.environ, **(env or {})},
        ).returncode
    if rc != 0:
        tail = "\n".join(log.read_text(errors="replace").splitlines()[-15:])
        raise StageFailed(f"`{' '.join(cmd)}` exited {rc}; see {log}\n{tail}")


def port_free(port: int) -> bool:
    with socket.socket() as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) != 0


def http(url: str, headers: dict[str, str] | None = None) -> tuple[int, str]:
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(errors="replace")


# --- stages -----------------------------------------------------------------------------------


def preflight(ctx: dict[str, Any]) -> dict[str, Any]:
    problems = []
    seen = {}
    for tool, args in (
        ("docker", ["info", "--format", "{{.ServerVersion}}"]),
        ("uv", ["--version"]),
        ("mvn", ["-v"]),
        ("node", ["--version"]),
        ("npm", ["--version"]),
        ("java", ["-version"]),
    ):
        exe = shutil.which(tool)
        if not exe:
            problems.append(f"{tool} not found")
            continue
        out = subprocess.run([exe, *args], capture_output=True, text=True)
        text = (out.stdout + out.stderr).strip().splitlines()
        seen[tool] = text[0] if text else ""
        if out.returncode != 0:
            problems.append(f"{tool} failed: {seen[tool]}")
    if "java" in seen and '"17' not in seen["java"]:
        problems.append(f"Java 17 is required, found: {seen['java']}")
    raw = data_root() / "raw"
    for name in RAW_FILES:
        if not (raw / name).is_file():
            problems.append(f"missing {raw / name} (download HI-Small from Kaggle; see README)")
    for port, what in ((API_PORT, "API"), (UI_PORT, "UI"), (5432, "Postgres"), (19092, "Redpanda")):
        if not port_free(port) and not ctx.get("stack_may_run"):
            problems.append(f"port {port} ({what}) is in use: stop the other stack (`make down`)")
    if problems:
        raise StageFailed("preflight: " + "; ".join(problems))
    return {
        "tools": seen,
        "data_root": str(data_root()),
        "compose_project": os.environ.get("COMPOSE_PROJECT_NAME"),
    }


def bootstrap(ctx: dict[str, Any]) -> dict[str, Any]:
    sh(["uv", "sync", "--frozen"], VAR / "bootstrap.log")
    return {}


def stack(ctx: dict[str, Any]) -> dict[str, Any]:
    sh(["make", "up"], VAR / "stack.log")
    return {}


def topics(ctx: dict[str, Any]) -> dict[str, Any]:
    sh(["make", "topics"], VAR / "topics.log")
    sh(["make", "register-schemas"], VAR / "topics.log")
    return {}


def lake(ctx: dict[str, Any]) -> dict[str, Any]:
    sh(["make", "iceberg", f"DS={DS}"], VAR / "lake.log")
    return {}


def model(ctx: dict[str, Any]) -> dict[str, Any]:
    if ctx["model"] == "train":
        sh(["make", "features", f"DS={DS}"], VAR / "model.log")
        sh(["make", "train", f"DS={DS}"], VAR / "model.log")
        return {"source": "trained locally (make features, make train)"}
    sh(
        ["uv", "run", "python", "-m", "ops.demo_model", "install", *ctx["artifact_args"]],
        VAR / "model.log",
    )
    return {"source": "champion artifact (ops.demo_model install)"}


def flink_build(ctx: dict[str, Any]) -> dict[str, Any]:
    # BEFORE `make up`: mvn replaces target/, and a JobManager started earlier keeps a stale
    # bind mount of the old directory (the jar is on the host but invisible in the container)
    sh(["make", "flink-build"], VAR / "flink_build.log")
    return {}


def flink(ctx: dict[str, Any]) -> dict[str, Any]:
    sh(["make", "flink-deploy", "MODE=eos", "CKPT=5s"], VAR / "flink.log")
    return {}


def thresholds(ctx: dict[str, Any]) -> dict[str, Any]:
    sh(["make", "seed-thresholds"], VAR / "thresholds.log")
    sh(["make", "apps"], VAR / "thresholds.log")
    return {}


def _count(sql: str) -> int:
    from ops import pipeline

    with pipeline.admin("aml") as c:
        return int(c.execute(sql).fetchone()[0])


def replay(ctx: dict[str, Any]) -> dict[str, Any]:
    log = VAR / "replay.log"
    env = {**os.environ}
    conns = []
    for bank in ("A", "B"):
        fh = log.open("ab")
        conns.append(
            subprocess.Popen(
                ["make", "connector-local", f"BANK={bank}", "IDLE=30"],
                cwd=ROOT, stdout=fh, stderr=subprocess.STDOUT, env=env,
            )
        )  # fmt: skip
    time.sleep(10)  # both connectors join their groups before the first record
    sh(
        ["make", "replay", f"DS={DS}", f"FROM={TEST_DAY}", f"TO={END_DAY}", "ASAP=1"],
        log,
    )
    for p in conns:
        p.wait(timeout=600)
    # drained: the alert count has not moved for 30 s (Flink emits after a checkpoint, 5 s)
    t0, last, last_change = time.monotonic(), -1, time.monotonic()
    while time.monotonic() - t0 < 600:
        n = _count("SELECT count(*) FROM alerts")
        if n != last:
            last, last_change = n, time.monotonic()
        elif time.monotonic() - last_change > 30 and n > 0:
            break
        time.sleep(5)
    else:
        raise StageFailed("the pipeline did not settle in 10 minutes (no alerts, or still moving)")
    return {"window": f"{TEST_DAY} (one test day, cold feature state)", "alerts": last}


def drafts(ctx: dict[str, Any]) -> dict[str, Any]:
    if not ctx["llm"]:
        return {"skipped": "DEMO_LLM is not set: drafts are off, no Claude call, $0"}
    if not os.environ.get("AML_ANTHROPIC_API_KEY"):
        raise StageFailed("DEMO_LLM=1 needs AML_ANTHROPIC_API_KEY in the environment")
    sh(
        [
            "uv", "run", "python", "-m", "services.agent.worker", "--enable", "--spend",
            "--workers", "1", "--max-usd", str(ctx["llm_usd"]),
        ],
        VAR / "drafts.log",
    )  # fmt: skip
    return {"cap_usd": ctx["llm_usd"]}


def verify(ctx: dict[str, Any]) -> dict[str, Any]:
    alerts = _count("SELECT count(*) FROM alerts")
    cases = _count("SELECT count(*) FROM cases")
    banks = _count("SELECT count(DISTINCT bank_id) FROM cases")
    if alerts == 0 or cases == 0:
        raise StageFailed(f"no alerts ({alerts}) or cases ({cases}) in Postgres")
    return {"alerts": alerts, "cases": cases, "banks_with_cases": banks}


def _spawn(cmd: Sequence[str], name: str, cwd: Path | None = None) -> int:
    VAR.mkdir(parents=True, exist_ok=True)
    fh = (VAR / f"{name}.log").open("ab")
    p = subprocess.Popen(
        list(cmd), cwd=cwd or ROOT, stdout=fh, stderr=subprocess.STDOUT, start_new_session=True
    )
    (VAR / f"{name}.pid").write_text(str(p.pid))
    return p.pid


def _wait_http(url: str, timeout_s: float, headers: dict[str, str] | None = None) -> int:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        try:
            status, _ = http(url, headers)
            if status < 500:
                return status
        except OSError:
            pass
        time.sleep(1)
    raise StageFailed(f"{url} did not answer in {timeout_s:.0f} s")


def ui(ctx: dict[str, Any]) -> dict[str, Any]:
    web = ROOT / "web"
    sh(["npm", "install", "--no-audit", "--no-fund", "--prefix", str(web)], VAR / "ui_install.log")
    _spawn(["uv", "run", "python", "-m", "services.api.main", "--port", str(API_PORT)], "api")
    _wait_http(f"http://127.0.0.1:{API_PORT}/healthz", 60)
    _spawn(["npm", "run", "dev", "--", "--host", "127.0.0.1"], "ui", cwd=web)
    _wait_http(f"http://127.0.0.1:{UI_PORT}/", 60)
    # through the dev server's proxy, as the browser does: the queue of one bank's cases
    from ops import pipeline

    with pipeline.admin("aml") as c:
        bank = c.execute(
            "SELECT bank_id FROM cases GROUP BY 1 ORDER BY count(*) DESC LIMIT 1"
        ).fetchone()[0]
    status, body = http(
        f"http://127.0.0.1:{UI_PORT}/api/cases",
        {"X-Reviewer": "demo", "X-Bank": str(bank)},
    )
    if status != 200:
        raise StageFailed(f"GET /api/cases for bank {bank} gave {status}: {body[:200]}")
    n = len(json.loads(body)) if body.startswith("[") else len(json.loads(body).get("cases", []))
    return {
        "url": f"http://localhost:{UI_PORT}/",
        "login": f"reviewer: demo, bank: {bank} (a label, not authentication)",
        "cases_visible": n,
    }


STAGES: list[tuple[str, Callable[[dict[str, Any]], dict[str, Any]]]] = [
    ("preflight", preflight),
    ("bootstrap", bootstrap),
    ("flink_build", flink_build),
    ("stack", stack),
    ("topics", topics),
    ("lake", lake),
    ("model", model),
    ("flink", flink),
    ("thresholds", thresholds),
    ("replay", replay),
    ("drafts", drafts),
    ("verify", verify),
    ("ui", ui),
]


def git_sha() -> str:
    return subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True
    ).stdout.strip()


def run(args: argparse.Namespace) -> int:
    ctx: dict[str, Any] = {
        "model": args.model,
        "llm": bool(os.environ.get("DEMO_LLM")) and os.environ.get("DEMO_LLM") != "0",
        "llm_usd": os.environ.get("DEMO_LLM_USD", "0.50"),
        "artifact_args": args.artifact_args,
        "stack_may_run": args.only not in (None, "preflight"),
    }
    names = [n for n, _ in STAGES]
    todo = [
        (n, f)
        for n, f in STAGES
        if (args.only is None or n == args.only)
        and (args.start is None or names.index(n) >= names.index(args.start))
    ]
    out = ROOT / "results" / "M11" / "demo_timing.json"
    doc: dict[str, Any] = {
        "check": "make demo timing (M11 step 5)",
        "dataset": DS,
        "budget_s": args.budget_s,
        "model_path": args.model,
        "stages": [],
        "git_sha": git_sha(),
        "note": args.note or os.environ.get("DEMO_NOTE", ""),
    }
    t_all = time.monotonic()
    failure = None
    for name, fn in todo:
        t0 = time.monotonic()
        print(f"[demo] {name} ...", flush=True)
        try:
            detail = fn(ctx)
            status = "ok"
        except StageFailed as e:
            detail, status, failure = {"error": str(e)}, "failed", (name, str(e))
        except Exception as e:  # noqa: BLE001
            detail, status, failure = {"error": repr(e)}, "failed", (name, repr(e))
        seconds = round(time.monotonic() - t0, 1)
        doc["stages"].append({"stage": name, "seconds": seconds, "status": status, **detail})
        print(f"[demo] {name}: {status} in {seconds:.0f} s", flush=True)
        if failure:
            break
    total = round(time.monotonic() - t_all, 1)
    doc["total_seconds"] = total
    doc["within_budget"] = failure is None and total <= args.budget_s
    cum, over = 0.0, None
    for s in doc["stages"]:
        cum += s["seconds"]
        if over is None and cum > args.budget_s:
            over = s["stage"]
    doc["first_stage_past_budget"] = over
    doc["status"] = "failed" if failure else "ok"
    doc["finished_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    if args.timing_out:
        out = Path(args.timing_out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, indent=2) + "\n")
    print(f"[demo] total {total:.0f} s of {args.budget_s} s -> {out}")
    if failure:
        print(f"[demo] FAILED at {failure[0]}:\n{failure[1]}", file=sys.stderr)
        return 1
    ui_stage = next((s for s in doc["stages"] if s["stage"] == "ui"), None)
    if ui_stage and not args.no_serve:
        print(
            f"\nDemo is up: {ui_stage['url']}  ({ui_stage['login']})\nStop it with: make demo-stop"
        )
    return 0


FULL_EXTRA = [
    ("eval", ["make", "eval", f"DS={DS}", "FINAL=1"]),
    ("parity", ["make", "parity", f"DS={DS}"]),
    ("restart-test", ["make", "restart-test", f"DS={DS}"]),
    ("latency-matrix", ["make", "latency-matrix", f"DS={DS}"]),
    ("golden-run", ["make", "golden-run"]),
    ("chaos", ["make", "chaos", "RUNS=20"]),
]


def full(args: argparse.Namespace) -> int:
    """The demo, then every HI-Small measurement from scratch, each one timed. Hours, not minutes:
    the chaos runs alone are 20 x ~5 minutes. Free of Claude calls. Needs the flink job and the
    apps stopped for parity and restart-test (they run their own), so the demo is stopped first."""
    rc = run(args)
    if rc:
        return rc
    stop()
    out, rows = ROOT / "results" / "M11" / "demo_full_timing.json", []
    for name, cmd in FULL_EXTRA:
        t0 = time.monotonic()
        try:
            sh(cmd, VAR / f"full_{name}.log")
            status = "ok"
        except StageFailed as e:
            status = f"failed: {str(e).splitlines()[0]}"
        rows.append({"step": name, "seconds": round(time.monotonic() - t0, 1), "status": status})
        print(f"[demo-full] {name}: {status} in {rows[-1]['seconds']:.0f} s", flush=True)
    out.write_text(json.dumps({"git_sha": git_sha(), "steps": rows}, indent=2) + "\n")
    return 0 if all(r["status"] == "ok" for r in rows) else 1


def stop() -> int:
    for name in ("ui", "api"):
        pid_file = VAR / f"{name}.pid"
        if pid_file.is_file():
            try:
                os.killpg(int(pid_file.read_text()), signal.SIGTERM)
            except (OSError, ValueError):
                pass
            pid_file.unlink()
    for cmd in (["make", "apps-stop"], ["make", "flink-stop"]):
        subprocess.run(cmd, cwd=ROOT)
    print(
        "stopped the API, the UI, the scorer, the alert service and the Flink job; "
        "the docker stack is still up (`make down`)"
    )
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--model", choices=["train", "artifact"], default="train")
    r.add_argument("--from", dest="start", choices=[n for n, _ in STAGES])
    r.add_argument("--only", choices=[n for n, _ in STAGES])
    r.add_argument("--budget-s", type=int, default=BUDGET_S)
    r.add_argument("--no-serve", action="store_true")
    r.add_argument("--timing-out")
    r.add_argument("--note", default="")
    r.add_argument("artifact_args", nargs="*", help="passed to ops.demo_model install")
    f = sub.add_parser("full")
    f.set_defaults(model="train", start=None, only=None, budget_s=BUDGET_S, no_serve=True,
                   timing_out=None, note="demo-full", artifact_args=[])  # fmt: skip
    sub.add_parser("stop")
    args = p.parse_args(argv)
    return {"run": run, "full": full}[args.cmd](args) if args.cmd != "stop" else stop()


if __name__ == "__main__":
    raise SystemExit(main())
