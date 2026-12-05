# `make demo` and `make demo-full`

## `make demo` (HI-Small, one command, $0 Claude API)

```bash
export AML_DATA_ROOT=/path/with/raw   # raw/HI-Small_Trans.csv and raw/HI-Small_Patterns.txt
make demo                              # open http://localhost:5173/ , reviewer "demo", bank A or B
make demo-stop
```

Stages (`ops/demo.py`; each stage's log is `var/demo/<stage>.log`): preflight (tools, ports and the raw
files), bootstrap (`uv sync`), Flink jar build (before the stack: Maven replaces `target/`, and a
JobManager that is already running keeps a stale bind mount of the old directory), `make up`,
topics and schemas, the lake (`make iceberg`), the model (`make features`, `make train`, locally),
the live Flink job, thresholds and the scorer and alert service, one replayed test day
(2022-09-09, cold feature state), a check that alerts and cases are in Postgres, and the API and UI.

**Timing.** Measured on a fresh clone with new docker volumes, a new data root (the raw files
linked, the Iceberg warehouse built from scratch) and **warm** docker, uv, Maven and npm caches, and the HI-Small files read from a local copy (not downloaded):
see [`results/M11/demo_timing.json`](../results/M11/demo_timing.json) (per stage, with the git SHA
and the conditions) and the results table. The 30-minute budget is met; the slowest stage is the
model (features plus training), which is why the champion is not shipped as a download. A first
run on a new machine pulls images and packages first and takes longer: **not measured**. The first
attempt (`demo_timing_attempt1_failed.json`) failed at the Flink deploy because a container name
was hard-coded to the compose project name; fixed, and the whole run repeated from nothing.

**What it shows and what it does not.** The replay starts from empty feature state, so features and
alert counts differ from the batch evaluation (which warms up on the whole history); the demo is for
looking at the pipeline and the review UI, not for reproducing the test metrics (`make eval`).
The model is trained fresh, so its scores are close to, but not bit-identical with, the
registered champion of the results table.

**Drafts.** Off by default (`config/agent.yaml`). `DEMO_LLM=1 AML_ANTHROPIC_API_KEY=... make demo`
drafts cases after the replay with a dollar ceiling, `DEMO_LLM_USD` (default 0.50, one worker, so at
most one case of overshoot).

**The pre-check.** `uv run python -m ops.demo_precheck --down-main --project <new-name>` clones the
current commit into `/tmp`, runs `make demo` there in its own docker compose project, and copies the
timing into `results/M11/`. It stops the working stack first (`make down`; it never deletes a
volume) because the host ports are the same. Its volumes (`<project>_pgdata`, `<project>_redpanda-data`)
stay; remove them yourself when you do not need them (the repo's guard blocks volume deletion).

## `make demo-full`

The demo, then every HI-Small measurement from scratch, each timed into
`results/M11/demo_full_timing.json`: `make eval FINAL=1` (logs a test-split read; refuses an
unattested model), `parity`, `restart-test`, `latency-matrix`, `golden-run` and `chaos RUNS=20`.
Hours, not minutes (the chaos runs alone are 20 x about 5 minutes, `results/M08/summary.json`).
Free of Claude calls. **Not run** for this packaging pass: no total is claimed.
It does not rebuild HI-Medium, HI-Large or the cloud runs (those need AWS and the owner's approval).
