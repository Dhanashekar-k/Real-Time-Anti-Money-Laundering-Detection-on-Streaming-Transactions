# stream-aml — instructions for Claude Code

Real-time anti-money-laundering detection on IBM's synthetic AML transactions. A portfolio project: every claim must be backed by a reproducible measurement.

Pipeline: replayer → two simulated banks (different formats) → config-driven connectors → Kafka (`tx.canonical`) → Flink/Java event-time features → XGBoost scorer → alert service (Postgres, idempotent, outbox) → Claude case-draft worker with a validator → React review UI → retrain by hand (MLflow, promotion gate; no Airflow schedule, D72). v2 adds per-bank isolation (Postgres row-level security), four human-in-the-loop loops with maker-checker approvals, a drift monitor and measured hallucination rates. Batch side: Spark + Iceberg computes the same features for training.

## Source of truth: read before acting
- `manual/milestones/Mxx_*.md`: the plan for the milestone in progress. Read it before planning or coding.
- `manual/01_plan_review_and_changes.md`: why the design is what it is.
- `features/spec.yaml`: feature definitions and **exact** semantics (ordering, windows, nulls, money). Spark (`features/reference.py`) and Flink both implement it; `tests/golden/` holds the vectors both must reproduce.
- `contracts/`: Avro schemas, Postgres DDL, agent output schema. Change only when asked; bump versions; keep Avro BACKWARD-compatible.
- `docs/decisions.md`: decision log. Add an entry whenever a design choice is made or changed.

## Hard rules
1. **Never invent, estimate or round a metric into existence.** Numbers in `docs/results.md`, the README or chat summaries come only from files in `results/` written by scripts. If something isn't measured, write "TBD (not measured)".
2. **No label leakage.** `is_laundering`, pattern data and `split` never enter Kafka topics, feature lists, evidence queries or prompts. Tests in `tests/leakage/` must pass before any milestone closes.
3. **Tests first** for: golden feature vectors, parity, connector mappings, agent validator, reconciliation, promotion gate.
4. **Human-owned code.** Files or blocks marked `OWNER: human` (`features/reference.py` window logic, `AccountFeatureFunction`, `JoinHalvesFunction`, `DedupeFunction`, the checkpoint/sink block in `FeatureJob`, `services/agent/validator.py`, `ops/reconcile.py:compare`). Scaffold signatures, tests and `TODO(human)` markers. **Don't write the bodies unless the user says "implement it".** If asked to implement, explain the code line by line afterwards.
   **Provenance acceptance is human-only (D68).** Never edit `config/provenance_accepted.yaml` in any way: no SHA, no reason text, no shell edit, in any permission mode, and never draft an entry to be pasted in. After a commit under `features/`, `batch/` or `ml/`, hand the user the full SHAs, the changed files and a `git show <sha> -- features batch ml` command for each, then stop whatever needs the attestation. Don't get round it with `--allow-unattested`.
5. **Cloud safety.** All AWS-touching make targets are named `cloud-*`, and the user approves each one. Never run raw `terraform apply/destroy`, `helm install/uninstall`, `kubectl apply/delete` or destructive `aws` commands yourself, and never use `-auto-approve`. Terraform: S3 backend with `use_lockfile`, `default_tags` on every resource, **no NAT gateways**, **no `Service type: LoadBalancer`**, Strimzi `deleteClaim: true`, Glue jobs with a timeout and 0 retries. Run the `cost-guard` subagent on any `infra/` change.
6. **Secrets.** Never read `.env`, `~/.aws`, `~/.kaggle`. The app's Claude key is `AML_ANTHROPIC_API_KEY`. Never set, export or reference `ANTHROPIC_API_KEY` (it would switch Claude Code's own billing).
7. **Big data stays out of context.** Don't open files in `data/`. Inspect with `head`, `wc -l`, `duckdb -c "…"` or small Spark samples.
8. **Pinned versions.** If an API might differ from memory (Flink especially), check the docs for the pinned version, or the jar sources (`mvn dependency:sources`), before writing code. List what you checked.
9. **Small, reviewable steps.** Plan first for anything spanning more than one file. Commit after each green step with a conventional message. Never push.
10. **The AWS account is on the Free plan (no card).** EC2 and EKS node types are limited to `t3.micro`, `t3.small`, `t4g.micro`, `t4g.small`, `c7i-flex.large`, `m7i-flex.large`. EMR and MSK are not available; Spark in the cloud runs on AWS Glue 5.1. Build images for `linux/amd64`. Never propose other instance types or services without saying they need the Paid plan (decision D22).
11. **Tenant isolation (v2).** The API touches Postgres only as `aml_api` and only through `services/common/db.py:tenant_tx`, which sets `app.bank_id`, `app.role` and `app.user_id` with bound parameters. Never build those settings with string formatting, never connect the API as `aml_service` or `postgres`, and keep `make test-rls` green.

## Versions (pin the latest patch at M0; record in docs/decisions.md D-versions)
| Component | Version |
|---|---|
| Python | 3.11 (the same as AWS Glue 5.1, so Spark job code runs unchanged locally and on Glue) |
| Java | 17 (Maven 3.9) |
| Flink | 1.20.x LTS · `flink-connector-kafka` 3.4.0-1.20 · Flink K8s Operator latest supporting 1.20 |
| Spark | 3.5.x locally · AWS Glue 5.1 in the cloud (Spark 3.5.6) · `iceberg-spark-runtime-3.5_2.12` (latest 1.x for 3.5) |
| Kafka | Redpanda (local) · Strimzi + Kafka 4.2.x KRaft (EKS) |
| Postgres | 17 |
| ML | XGBoost (latest), LightGBM (optional), MLflow 3.x (aliases `champion`, `challenger`) |
| LLM | Anthropic Python SDK; models `claude-haiku-5-5`, `claude-sonnet-5-5`, `claude-opus-5-5`; the draft worker's policy is `sonnet_only` (`config/agent.yaml`, D66), so Haiku is no longer the default; structured outputs via `output_config.format` |
| Web | Vite + React + TypeScript, TanStack Query, Cytoscape.js |

## Data and naming conventions
- Datasets: `hi_small`, `hi_medium`, `hi_large`. Iceberg namespace `aml_<ds>`; catalog name `lake`.
- `tx_id` = `seq` from M1 (stable sort by timestamp, then source row). Total order is `(event_ts_ms, tx_id)`.
- Big data (raw CSVs, Iceberg warehouse, Spark spill) lives under `$AML_DATA_ROOT` (the external SSD, D37); targets that touch it fail fast if it is not mounted. `data/checksums.txt` stays in the repo.
- Accounts: `<bank_id>:<account_id>`. Time: `event_ts_ms` (epoch millis, UTC). Money: int64 minor units + int64 USD cents, via `features/money.py` (Decimal, ROUND_HALF_EVEN). No floats for money.
- Topics: `bank_a.raw`, `bank_b.raw`, `bank_c.raw`, `tx.canonical`, `tx.dlq`, `tx.late`, `tx.features`, `tx.scores`.
- Results: `results/Mxx/<ds>/*.json`. Every script that measures something writes JSON there, including the git SHA, dataset, config and timestamp.

## Commands (keep this list current as milestones add targets)
```
make up | up-all | down | ps | logs S=<svc> | rebuild   # local stack (compose profiles); rebuild = local mlflow image
make fmt | lint | tf-check | test | itest | test-rls    # quality; itest and test-rls need `make up`; tf-check = terraform fmt + validate
make topics                                          # create Kafka topics (idempotent; exits 1 on drift); needs `make up`
make help                                            # list the implemented targets. Targets for later milestones are stubs that exit 1
make fx DS= | fx-freeze DS= | iceberg DS=hi_small | eda DS= | split DS=   # M1 (fx = measure FX variance, fx-freeze = write fx_rates.yaml after review)
make golden | features DS= | rules DS= | train DS= | eval DS= FINAL=1   # M2
make replay DS= SPEEDUP=|RATE=|ASAP=1 [FROM= TO= BANK= DRY=1] | connectors | connector-local BANK= | register-schemas | onboard-check BANK= SAMPLE= | ingest-bench DS=   # M3 (connectors = compose apps profile; run make up and make topics first)
make flink-build | flink-test | flink-deploy MODE=eos|alo CKPT=5s | flink-stop | parity DS= | restart-test   # M4 (flink-test runs the human-tagged tests too)
make apps | apps-stop | seed-thresholds [MODE=] | latency-matrix DS= [CELLS=]   # M5 (test-rls also writes results/M07/hi_small/isolation.json, D69). Evidence scripts: python -m eval.m05_idempotency | eval.m05_hot_swap | eval.render_latency; local_bench: python -m eval.m04_local_bench
make agent [SPEND=1 DB= WORKERS=] | agent-cases DS= [SPLIT=val RECREATE=1] | agent-truth DS= [SPLIT=val] | agent-eval DS= STEP=prepare|price|run|score|render [SPEND=1 MAX_USD=15]   # M6 (agent = draft worker, off in config/agent.yaml, policy sonnet_only per D66, paid only with SPEND=1; agent-cases/-truth = step 9; agent-eval = the test-period eval: only STEP=run is paid, score and render are free, render writes docs/agent_eval.md only and never touches README.md; the prompt is frozen, D65). M6 evidence script, free: python -m eval.m06_close (needs make up and the SSD; writes dod.json)
make retrain AS_OF= [DB= TEST_ACCESS=1 DRY=1] | api | ui   # M7 (retrain = training set -> challenger -> gate; TEST_ACCESS=1 only when truth reaches the test period, logged; DRY=1 = only the GATE changes nothing: a build and a model version are still created and `challenger` moves; api and ui are built (M10)). M7 minimum loop (D72): python -m eval.m07_loop setup|decide|report (setup refuses if aml_m07_hi_small exists), eval.m07_degraded. Gate rule 2 (D73): mean of 5 seeds; python -m eval.m07_retrain_noise (runs once, needs the SSD). Nothing may bypass the scorer's swap guard
make golden-run [FORCE=1 SPEEDUP=600] | chaos RUNS=20 [FIRST= DURATION= FAULTS= SPEEDUP=600] | reconcile | drift-experiment [PHASE=false-alarm|shift|report SHIFT=bank=..,from_day=..,kind=amount_scale|currency_mix,factor=..]   # M8 (golden-run = the no-fault reference, cached in results/M08/golden/; the replayer takes --shift; the drift rules are score PSI and >= 3 retained features, the alert rate is a gauge only (D86 update 2); the shift experiment is a factor sweep (SHIFT=...factor=3|10|30), recovery is not measured, D29; the drift rules' scope is config/drift_rule_exclusions.yaml (ops/drift_stationarity.py), their alert-rate baseline results/M08/hi_small/drift_alert_rate_baseline.json (ops/drift_alert_baseline.py); chaos/golden/drift runs use Flink source idleness 0, D86; chaos needs it, make up-all, make flink-build, the SSD and no `make apps`; reconcile = re-summarize run_*/reconcile.json into summary.json; `ops/reconcile.py:compare` is OWNER: human, written 2026-12-04, exact score equality; the scorer runs with --inference-threads 1 in chaos runs, so `make golden-run FORCE=1` after the pin (`python -m ops.reconcile recompare --run i` re-runs it on a saved run); `python -m ops.fault_injection --run i --plan-only` prints a run's fault plan; the Pipeline dashboard is generated by infra/compose/grafana/build_dashboard.py)
make bank-c-sample | budget-threshold [BANK=C] OWNERS=3 DS= | replay ... OWNERS=3   # M10 Part A (bank-c-sample: the customer's 1,000-row sample file under data/samples/; budget-threshold: budget rule per bank under the 3-owner split from the champion's validation scores, writes results/M10/<ds>/thresholds_owners3.json; replay OWNERS=3 adds Bank C at replay time, D87 b). Platform side (D88): config/banks.yaml registry; make topics GROW=1; onboard-check HEADER=1; make seed-thresholds MODE= FILE= VERSION=. Timer: python -m ops.onboard_timer start|step|code-change|stop (docs/onboarding.md). Mapping assistant: python -m tools.propose_mapping (needs AML_ANTHROPIC_API_KEY; hard cap $1 for M10)
make api [DB=aml_m10_study] | ui | study-seed R=3|4|5 | study-reset R=Rn | triage-export | triage-summary   # M10 Part B (api = review API as aml_api; ui = Vite dev server; study per docs/triage_study.md; dry run: python -m scripts.study_dry_run)
make results | demo | demo-stop | demo-full           # M11 (results = tools/render_results.py -> the full table in docs/results.md and the ten-row headline block in the README (`<!-- headline:start/end -->`), idempotent, TBD where unmeasured; demo = HI-Small from a clean clone to alerts + UI, timed per stage into results/M11/demo_timing.json, DEMO_LLM=1 adds capped live drafting; demo-full = every HI-Small measurement from scratch, hours)
make m13-search | m13-confirm   # M13 (D95; local, $0): Optuna study on HI-Medium validation PR-AUC (40 trials, resumable via var/m13/study.db) then the best trial x seeds 0-4 against the M02 baseline; results/M13/hi_medium/{tuning,confirm}.json; the shipped models do not change
make m13-t-thresholds | m13-t-final | m13-t-export | cloud-sagemaker-score-t [TRIAL=1] | cloud-sagemaker-fetch-t [TRIAL=1] | m13-t-eval   # M13 (D96): T = seed 4 of the best trial; thresholds on validation, one guarded HI-Medium test read, T-only scoring of HI-Large on SageMaker (cloud-*: approved), local evaluation with the D94 labels (no new Athena read)
make teardown-check [STACK=scale|glue|bootstrap|all]   # read-only AWS leftovers check: CLEAN = nothing of the stack is left (default scale); other stacks are listed as kept with their cost
make cloud-bootstrap | cloud-preflight | cloud-up [PROFILE=none|min12|q16] | cloud-images-build (local, free) | cloud-images | cloud-deploy | cloud-model-publish | cloud-replayer-readcheck | cloud-glue-run JOB= DS= | cloud-glue-spotcheck DS= | cloud-replay | cloud-report | cloud-down   # user-approved (AWS); the order is docs/runbook_session_a.md
make kind-rehearsal [STEP=all|up|images|deploy|publish|replay|report|down]   # free: the same charts on a local kind cluster, no AWS call
```

## Repo map
`batch/spark/` Spark jobs · `stream/replayer|connectors|flink-features/` streaming · `ml/` training, thresholds, gate · `eval/` evaluation · `services/scorer|alerts|agent|api/` · `web/` UI · `ops/` chaos + reconcile · `infra/compose|terraform|helm/` · `tests/unit|golden|leakage|parity|integration/` · `results/` measured outputs · `docs/` decisions, generated results, runbooks · `manual/` the build manual.

## Style
Python: ruff (format + lint), type hints on public functions, pytest markers `unit` (default), `integration`, `slow`. Java: package `com.streamaml.features`; pure logic in plain classes (`FeatureMath`) with JUnit tests; Flink operators thin. TypeScript: strict mode. Logs as JSON lines with `tx_id` when relevant.
