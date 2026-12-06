# Run it locally

Everything here runs on one machine with Docker. No AWS account and no paid API call is needed. For the cloud, see [`deploy_aws.md`](deploy_aws.md).

**Contents:** [1. Prerequisites](#1-prerequisites) · [2. Get the data](#2-get-the-data) · [3. One command: `make demo`](#3-one-command-make-demo) · [4. Step by step](#4-step-by-step-what-make-demo-does) · [5. Tests and checks](#5-tests-and-checks) · [6. Reproduce the measurements](#6-reproduce-the-measurements) · [7. Optional: Claude drafts](#7-optional-claude-case-drafts) · [8. Ports](#8-ports-and-local-uis) · [9. Troubleshooting](#9-troubleshooting)

---

## 1. Prerequisites

| Tool | Version | Check |
|---|---|---|
| macOS or Linux | every local run and the demo timing were on macOS (Apple silicon); CI runs the lint and the unit tests on Ubuntu, and the full local stack was not run on Linux | |
| Docker with Compose | Docker 29.4.1 was used for the demo timing. Memory to give Docker: TBD (not measured) | `docker compose version` |
| `uv` and Python | Python 3.11 only (`pyproject.toml` requires `>=3.11,<3.12`, the same as AWS Glue 5.1); uv 0.10.8 (the version CI pins and the demo timing used) | `uv --version`, `uv python list` |
| Java and Maven | Java 17 (`make demo` refuses any other); Maven 3.10.1 was used ([D32](decisions.md)) | `java -version`, `mvn -v` |
| Node.js | Node v26.0.0 and npm 11.12.1 were used; no minimum version is pinned in the repository | `node -v` |
| Free disk | TBD (not measured). Two sizes that are recorded: `HI-Small_Trans.csv` is 475,664,283 bytes ([`ingest.json`](../results/M01/hi_small/ingest.json)) and `HI-Large_Trans.csv` is 17,052,760,651 bytes ([`source_counts.json`](../results/M09/hi_large/source_counts.json)); the Iceberg warehouse and the Spark spill were not measured | `df -h` |
| Free ports | 5432, 8000, 5173, 19092 (the demo's pre-check refuses to start if one is taken); the rest are in [section 8](#8-ports-and-local-uis) | |

## 2. Get the data

The dataset is IBM's synthetic AML transactions ([Kaggle](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml), licence CDLA-Sharing-1.0). It is **not** in this repository.

1. Download `HI-Small_Trans.csv` and `HI-Small_Patterns.txt` (enough for the demo and every HI-Small result). `HI-Medium_*` and `HI-Large_*` are only needed for the larger-scale work.
2. Put them in a `raw/` folder under a data root of your choice, ideally a fast disk with space:

```bash
export AML_DATA_ROOT=/path/to/data          # the Makefile default is the author's external SSD; always set it
mkdir -p "$AML_DATA_ROOT/raw"
mv HI-Small_Trans.csv HI-Small_Patterns.txt "$AML_DATA_ROOT/raw/"
```

Every target that touches the data fails fast with `SSD not mounted at <path>` if `$AML_DATA_ROOT` is not a directory, and `make demo` also checks that the two HI-Small files are in `raw/`. Checksums of the expected files are in [`data/checksums.txt`](../data/checksums.txt).

## 3. One command: `make demo`

```bash
git clone https://github.com/Dhanashekar-k/Real-Time-Anti-Money-Laundering-Detection-on-Streaming-Transactions.git stream-aml
cd stream-aml
export AML_DATA_ROOT=/path/to/data
make demo
```

When it finishes, open **http://localhost:5173**, sign in as reviewer `demo` with bank `A` or `B` (a typed label, not authentication, [D69](decisions.md)), and open a case from the queue.

```bash
make demo-stop     # stops the API, UI, scorer, alert service and Flink job; the Docker stack stays up
make down          # stops the Docker stack too (keeps the volumes)
```

What it does, in order: checks tools, ports and files → `uv sync` → builds the Flink job → starts the Docker stack → creates topics and registers schemas → loads the CSV into Iceberg → computes features and trains the model locally → starts the Flink job → seeds thresholds, starts the scorer and alert service → replays one test day (2022-09-09) through two bank connectors → checks that alerts and cases reached Postgres → starts the API and UI. Each stage logs to `var/demo/<stage>.log`, and the per-stage times go to `results/M11/demo_timing.json`.

**Time:** 842.8 s (14.05 minutes; the 30-minute budget was met) on the author's laptop from a clean clone, with a new compose project, the Iceberg warehouse built from scratch, the raw files read from a local copy, and **warm** Docker, uv, Maven and npm caches. The slowest stage is the model (features plus training), 657.0 s; the replay is 90.5 s ([`demo_timing.json`](../results/M11/demo_timing.json)). A first run on a new machine also pulls images and packages: not measured. Details: [`demo.md`](demo.md).

**What the demo is and is not:** it starts the stream from empty feature state and trains a fresh model, so its alert counts are not the test metrics. To reproduce a measurement, use the targets in [section 6](#6-reproduce-the-measurements).

<!-- VIDEO PLACEHOLDER: `make demo` sped up, then the review UI (docs/demos.md, video 3). -->

## 4. Step by step (what `make demo` does)

Use this when you want to see or rerun one stage. Run from the repository root with `AML_DATA_ROOT` set.

| # | Command | What it does |
|---|---|---|
| 1 | `make bootstrap` | installs the Python environment (`uv sync`) and the Maven dependencies |
| 2 | `make flink-build` | builds the Flink feature job's jar; do it before `make up`, because Maven replaces `target/` and a running JobManager keeps a stale mount of the old one ([`demo.md`](demo.md)) |
| 3 | `make up` (or `make up-all`) | starts Redpanda (Kafka), Postgres, Flink, MLflow; `up-all` adds Prometheus and Grafana |
| 4 | `make topics` then `make register-schemas` | creates the Kafka topics (`topics.sh` plus `config/banks.yaml`); registers the canonical Avro schema |
| 5 | `make iceberg DS=hi_small` | CSV and patterns → Iceberg tables `aml_hi_small.raw_transactions` and `.patterns`, with the 60/20/20 time split (needs `make up`) |
| 6 | `make features DS=hi_small` | the 85 features in Spark → `aml_hi_small.features_tx` |
| 7 | `make train DS=hi_small` | XGBoost (2 variants × 5 seeds) into MLflow; picks the champion and per-bank thresholds |
| 8 | `make flink-deploy MODE=eos CKPT=5s` | starts the streaming feature job, exactly-once, 5 s checkpoints |
| 9 | `make seed-thresholds` then `make apps` | loads the per-bank thresholds into Postgres; starts the scorer and alert service as host processes (they refuse a model that fails the provenance gate, [D68](decisions.md)) |
| 10 | `make connector-local BANK=A IDLE=30` and `BANK=B` (two terminals) | the bank connectors as host processes |
| 11 | `make replay DS=hi_small FROM=2022-09-09 TO=2022-09-10 ASAP=1` | replays one test day as the banks' native records |
| 12 | `make api` then `make ui` (two terminals) | review API on :8000 as the restricted `aml_api` role; UI on :5173 |

Third bank: `make topics GROW=1` (adds the partitions Bank C needs), then `make replay ... OWNERS=3` with its connector running (see [`onboarding.md`](onboarding.md)).

`make help` lists every implemented target with a one-line description.

## 5. Tests and checks

| Command | Needs | What it checks |
|---|---|---|
| `make lint` | nothing | ruff lint and format |
| `make test` | nothing (no services, no data) | unit tests, golden feature vectors, label-leakage tests |
| `make flink-test` | Java, Maven | every Flink job test, including the human-tagged ones |
| `cd web && npm ci && npm run typecheck && npm run build && npm test` | Node | the UI type-checks, builds and passes its unit tests |
| `make itest` | `make up` | integration tests against the running stack |
| `make test-rls` | `make up` | tenant isolation on a throwaway database; writes `results/M07/hi_small/isolation.json` |
| `make tf-check` | Terraform | `terraform fmt -check` and `validate` for every root, plus an offline plan test of the node profiles; no AWS call |

On pushes to `main` and on pull requests, CI runs lint and the tests that need no services, the compose-file check, `make tf-check` and the web job ([`.github/workflows/ci.yml`](../.github/workflows/ci.yml)); the Java build has its own workflow.

## 6. Reproduce the measurements

Each target writes a JSON file under `results/` (with the git SHA and config), and `make results` regenerates [`results.md`](results.md) and the headline block of the README from those files. The Time column holds only durations that a results file records; "not recorded" means none does.

| Result | Command | Time |
|---|---|---|
| Model metrics on the test split | `make eval DS=hi_small FINAL=1` (logs the test-split read) | not recorded |
| Spark = Flink feature parity | `make parity DS=hi_small` | the Flink job ran 1,964.954 s (`job_seconds` in [`parity.json`](../results/M04/hi_small/parity.json)); the whole target is not recorded |
| Exactly-once under restarts | `make restart-test DS=hi_small` | not recorded |
| Ingest-to-alert latency | `make latency-matrix DS=hi_small` | 300 s per cell (`seconds_per_cell` in [`latency_matrix.json`](../results/M05/hi_small/latency_matrix.json)); the total is not recorded |
| 20 fault-injection runs | `make up-all`, `make flink-build`, `make golden-run`, then `make chaos RUNS=20` (no `make apps`) | 300 s configured per run (`config.duration_s` in each `results/M08/run_<i>/reconcile.json`); the total is not recorded |
| Drift monitor | `make drift-experiment PHASE=false-alarm`, then `PHASE=shift SHIFT="bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=3"` | not recorded |
| LLM evaluation (paid) | `make agent-eval DS=hi_small STEP=prepare`, then `STEP=price`, `STEP=run SPEND=1 MAX_USD=15`, `STEP=score`, `STEP=render` | not recorded |
| HI-Medium tuning (model T) | `make m13-search`, `make m13-confirm`, `make m13-t-thresholds`, `make m13-t-final` (needs the `HI-Medium_*` files and the HI-Medium Iceberg and feature tables) | the 40 search trials' recorded seconds add up to 6,484.5 s ([`tuning.json`](../results/M13/hi_medium/tuning.json)); the confirmation fits and the other steps are not recorded |
| Everything on HI-Small from scratch | `make demo-full` | not run, so no total ([`demo.md`](demo.md)) |
| Regenerate the tables | `make results` | not recorded |

## 7. Optional: Claude case drafts

The draft worker is **off by default** (`config/agent.yaml: enabled: false`) and calls the paid API only when told to:

```bash
export AML_ANTHROPIC_API_KEY=sk-ant-...      # the app's own variable; never ANTHROPIC_API_KEY
DEMO_LLM=1 make demo                          # drafts cases during the demo, capped at DEMO_LLM_USD (default 0.50)
```

The cap is checked between cases, so one case of overshoot is possible ([`demo.md`](demo.md)). The evaluation of the validator and the frozen prompt is in [`agent_eval.md`](agent_eval.md).

## 8. Ports and local UIs

The compose ports bind to 127.0.0.1.

| Port | Service |
|---|---|
| 5173 | review UI (Vite, `make ui`) |
| 8000 | review API (`make api`) |
| 8081 | Flink UI |
| 5001 | MLflow (`MLFLOW_PORT`; 5000 is taken by macOS AirPlay) |
| 3000 | Grafana (`make up-all`; dashboards "Pipeline" and "Drift"; user `admin`, password from `GRAFANA_ADMIN_PASSWORD`, default `admin`) |
| 9090 | Prometheus (`make up-all`) |
| 8082 | Redpanda Console (`CONSOLE_PORT`) |
| 19092 | Kafka API |
| 18081 | Schema Registry |
| 19644 | Redpanda admin API and metrics |
| 5432 | Postgres |
| 18101, 18102, 18103 | connector metrics for banks A, B, C (compose `apps` profile) |
| 18201, 18202 | scorer and alert service metrics (`make apps`) |

The EKS and kind port-forwards use other ports so both can run at once: review UI 18080, API 18000, Grafana 13000, Flink UI **18082** (it was 18081, which is the Schema Registry's port above, until [D105](decisions.md)), and 19090 for Prometheus when asked for with `ONLY=prometheus`.

## 9. Troubleshooting

| Symptom | Fix |
|---|---|
| `SSD not mounted at ...` | `export AML_DATA_ROOT=...` in this shell; the directory must exist, and `raw/` in it must hold `HI-Small_Trans.csv` and `HI-Small_Patterns.txt` |
| `make demo` stops in preflight with `port N (...) is in use` | stop the other stack (`make down`) or the process on that port; MLflow and the Redpanda Console ports can be moved with `MLFLOW_PORT` and `CONSOLE_PORT` |
| `make demo` stops in preflight with `Java 17 is required` | the demo checks that `java -version` says 17 |
| `make flink-deploy` fails with `the jar exists on the host but /jobs/flink-features-0.1.0.jar is not visible in the JobManager container` | a build replaced `target/` while the stack was up, so the JobManager holds a stale mount. Recreate it: `docker compose -f infra/compose/docker-compose.yml --profile stream up -d --force-recreate flink-jobmanager`. This is what failed the first timed demo attempt ([`demo_timing_attempt1_failed.json`](../results/M11/demo_timing_attempt1_failed.json)); build before `make up` |
| `make apps` or `make seed-thresholds` refuses the model | the provenance gate ([D68](decisions.md)) needs the training run to record a clean tree and no later commit touching `features/`, `batch/` or `ml/` that is not on the reviewed list. Commit or discard changes under those folders and retrain. Adding a commit to `config/provenance_accepted.yaml` is a person's decision after reading its diff, not something to script |
| A parity, chaos, golden or drift run on the live topics never finishes after Bank C was added | these runs use Flink source idleness 0, so the watermark is the minimum over all partitions; once `tx.canonical` has Bank C's partitions, replay every registered bank (`OWNERS=3`) or use scratch topics (`PREFIX=`) ([`onboarding.md`](onboarding.md), section 7) |
| `make chaos` says `no cached golden run` | run `make golden-run` first; chaos also needs `make up-all`, `make flink-build` and no `make apps` |
| `make parity` or `make restart-test` fail or give odd counts | both need `make up`, the data root and `make flink-build`, and the compose connectors (`make connectors`) must be stopped |
| The last ~2 event-minutes of a stream never score after `make flink-stop` | the job's default source idleness (10 s) drops them when a real-time job is stopped with `--drain` while idle; the chaos, golden and drift runs avoid it with idleness 0. Known and not fixed ([`incidents.md`](incidents.md), section 1) |
| Spark runs out of memory | set `AML_SPARK_DRIVER_MEMORY` before the first Spark session (default 4g; HI-Medium needs 8g to 12g per the code comment in `batch/spark/common.py`); the Spark spill directory is under `$AML_DATA_ROOT/spill` |
| Start again from nothing | `make nuke-local` deletes the Postgres and Redpanda volumes (you type `nuke` to confirm) |
