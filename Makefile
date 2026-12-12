# stream-aml. Run `make help`. Targets for later milestones are stubs that exit 1 (so nothing can
# look green while doing nothing). Every AWS-touching target is named cloud-* and needs approval.

AML_ROOT := $(CURDIR)
export AML_ROOT

# Big data (raw files, Iceberg warehouse, Spark spill) lives on the external SSD (D37). Targets that
# touch it call $(ssd_check); `make up` does not, so the compose stack starts without the SSD.
AML_DATA_ROOT ?= /Volumes/Shekar_ssd/project_2
export AML_DATA_ROOT
ssd_check = @test -d "$(AML_DATA_ROOT)" || { echo "SSD not mounted at $(AML_DATA_ROOT)" >&2; exit 2; }

COMPOSE      := docker compose -f infra/compose/docker-compose.yml
PROFILES_UP  := --profile core --profile stream --profile ml
PROFILES_EXTRA := --profile obs
# `up-all` does not start the connectors (a stale image would run old code, and they need `make topics`);
# `down`, `ps` and `logs` do see them.
PROFILES_ALL := $(PROFILES_UP) $(PROFILES_EXTRA) --profile apps

# Stub for a target a later milestone adds: fail loudly instead of passing silently.
stub = @echo "make $@: not implemented yet (added in $(1))" >&2; exit 1

.DEFAULT_GOAL := help

.PHONY: help up up-all rebuild down ps logs nuke-local dirs bootstrap fmt lint tf-check test itest test-rls topics \
	iceberg fx fx-freeze fx-check money-check eda split golden features rules train eval replay connectors onboard-check register-schemas connector-local ingest-bench bank-c-sample budget-threshold study-seed study-reset triage-export triage-summary \
	flink-build flink-test flink-deploy flink-stop parity restart-test apps apps-stop latency-matrix seed-thresholds latency-table latency-fit accounting \
	agent agent-cases agent-truth agent-eval api ui retrain chaos golden-run reconcile drift-experiment results demo demo-stop demo-full \
	teardown-check cloud-bootstrap cloud-up cloud-images cloud-deploy cloud-replay cloud-throughput kind-throughput \
	guard-crt cloud-images-build cloud-report cloud-preflight cloud-down cloud-model-publish cloud-replayer-readcheck kind-rehearsal cloud-glue-package cloud-llm-secret cloud-port-forward kind-llm-secret kind-port-forward cloud-glue-up cloud-glue-run cloud-glue-validate cloud-glue-spotcheck cloud-glue-down \
	sagemaker-export sagemaker-plan sagemaker-match m13-search m13-confirm m13-t-thresholds m13-t-final m13-t-export m13-t-eval cloud-sagemaker-score-t cloud-sagemaker-fetch-t sagemaker-export-champion sagemaker-diagnose sagemaker-s-thresholds sagemaker-s-final cloud-sagemaker-up cloud-sagemaker-upload cloud-sagemaker-train cloud-sagemaker-score-large cloud-sagemaker-eval cloud-sagemaker-down

help: ## list targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z0-9_-]+:.*## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

# ------------------------------------------------------------------ local stack (M00)
dirs:
	@mkdir -p var/warehouse var/flink-checkpoints var/mlflow stream/flink-features/target

# Every build of the local MLflow image gets a new image ID even with all layers cached, and
# compose recreates the container when the ID changes. So `up` never builds; the image is built
# only when its Dockerfile is newer than the stamp (or by `make rebuild`).
MLFLOW_STAMP := var/.built-mlflow

$(MLFLOW_STAMP): infra/compose/mlflow/Dockerfile | dirs
	$(COMPOSE) --profile core --profile ml build mlflow
	@touch $@

rebuild: ## force a rebuild of the local images (mlflow)
	@rm -f $(MLFLOW_STAMP)
	@$(MAKE) --no-print-directory $(MLFLOW_STAMP)

up: dirs $(MLFLOW_STAMP) ## start core + stream + ml and wait until healthy
	$(COMPOSE) $(PROFILES_UP) up -d --wait

up-all: dirs $(MLFLOW_STAMP) ## start everything, including Prometheus and Grafana
	$(COMPOSE) $(PROFILES_UP) $(PROFILES_EXTRA) up -d --wait

down: ## stop all services (keeps volumes)
	$(COMPOSE) $(PROFILES_ALL) down --remove-orphans

ps: ## service status and health
	@$(COMPOSE) $(PROFILES_ALL) ps --format 'table {{.Service}}\t{{.Status}}\t{{.Ports}}'

logs: ## follow one service: make logs S=redpanda
	@test -n "$(S)" || { echo "usage: make logs S=<service>" >&2; exit 2; }
	$(COMPOSE) $(PROFILES_ALL) logs -f --tail=200 $(S)

nuke-local: ## DELETE all compose volumes (Postgres, Redpanda data); you type "nuke" to confirm
	@[ -t 0 ] || { echo "nuke-local needs an interactive terminal to confirm (stdin is not a TTY)" >&2; exit 2; }
	@printf 'This deletes the Postgres and Redpanda volumes. Type "nuke" to continue: '; read -r answer; [ "$$answer" = nuke ] || { echo "aborted" >&2; exit 1; }
	$(COMPOSE) $(PROFILES_ALL) down -v --remove-orphans

bootstrap: ## uv sync (+ maven offline deps once the Flink module exists)
	uv sync
	@if [ -f stream/flink-features/pom.xml ]; then mvn -B -q -f stream/flink-features/pom.xml dependency:go-offline; fi

# ---------------------------------------------------------------------- quality
fmt: ## format code (ruff, and terraform fmt when terraform is installed)
	uv run ruff format .
	uv run ruff check --fix .
	@if command -v terraform >/dev/null; then terraform fmt -recursive infra/terraform; fi

lint: ## ruff check + format check
	uv run ruff check .
	uv run ruff format --check .

tf-check: ## terraform fmt -check + validate for every root (own TF_DATA_DIR, never the backend of a real init) + offline plan test of the node profiles (no AWS access needed)
	terraform fmt -check -recursive infra/terraform
	@for d in $$(find infra/terraform -name '*.tf' -not -path '*/.terraform/*' -exec dirname {} \; | sort -u); do \
		echo "validate $$d"; \
		export TF_DATA_DIR=$(CURDIR)/var/tf-check/$$(echo $$d | tr / _); \
		terraform -chdir=$$d init -backend=false -input=false >/dev/null && terraform -chdir=$$d validate || exit 1; \
	done
	ops/tf_offline_test.sh infra/terraform/envs/scale   # plans every node profile with a mock provider: no AWS call

test: ## unit and golden/leakage tests (no services needed)
	uv run pytest -m "not integration"

itest: ## integration tests (need `make up`)
	uv run pytest -m integration

test-rls: ## tenant-isolation tests on a throwaway database (need `make up`); writes results/M07/hi_small/isolation.json
	uv run pytest -m integration tests/integration/test_contracts_db.py -k "rls or schema or migrated"
	uv run python -m eval.m05_isolation --ds hi_small

topics: ## create Kafka topics from topics.sh + config/banks.yaml (idempotent; fails on drift; GROW=1 adds partitions a bank's range needs; needs `make up`)
	@AML_TOPICS_GROW=$(if $(GROW),1,0) bash infra/compose/topics.sh

# ------------------------------------------------------------------ data in Iceberg (M01)
# DS is hi_small | hi_medium. Needs the raw files in $(AML_DATA_ROOT)/raw and `make up` (the Iceberg catalog is
# in the compose Postgres). HI-Medium wants a bigger driver: AML_SPARK_DRIVER_MEMORY=10g make iceberg ...
require_ds = $(if $(DS),,$(error DS is required, e.g. make $@ DS=hi_small))

fx: ## measure implied FX rates per currency pair (writes results/M01/<ds>/fx_variance.json only)
	$(require_ds)
	$(ssd_check)
	uv run python -m batch.spark.fx --ds $(DS)

fx-freeze: ## write features/fx_rates.yaml from a reviewed fx_variance.json (no Spark, no SSD)
	$(require_ds)
	uv run python -m batch.spark.fx_freeze --ds $(DS)

fx-check: ## compare a measured fx_variance.json with the frozen table; exit 1 on a difference; writes nothing
	$(require_ds)
	uv run python -m batch.spark.fx_freeze --ds $(DS) --check

iceberg: ## CSV + patterns -> Iceberg tables aml_<ds>.raw_transactions / .patterns (needs the frozen FX table)
	$(require_ds)
	$(ssd_check)
	uv run python -m batch.spark.csv_to_iceberg --ds $(DS)
	uv run python -m batch.spark.patterns --ds $(DS)

money-check: ## recompute every row's money with features/money.py (DuckDB reads the table) -> money_parity.json
	$(require_ds)
	$(ssd_check)
	uv run python -m batch.spark.money_check --ds $(DS)

eda: ## EDA -> results/M01/<ds>/eda.json and docs/eda_<ds>.md (needs make up and the SSD)
	$(require_ds)
	$(ssd_check)
	uv run python -m batch.spark.eda --ds $(DS)

split: ## recompute the 60/20/20 temporal split from the table and write split.json
	$(require_ds)
	$(ssd_check)
	uv run python -m batch.spark.split --ds $(DS)

# --------------------------------------------------------------------- later milestones
golden: ## oracle: name list + golden vectors + oracle contract (skips/xfails name what is still open)
	uv run python -m features.expand --check
	uv run pytest tests/golden tests/unit/test_expand.py tests/unit/test_reference_contract.py tests/unit/test_vectors.py tests/unit/test_tx_features.py -rsx

features: ## Spark features: raw_transactions -> aml_<ds>.features_tx + results/M02/<ds>/features.json (needs make up and the SSD)
	$(require_ds)
	$(ssd_check)
	uv run python -m batch.spark.features --ds $(DS)

rules: ## rules baseline: tune on train, score val -> results/M02/<ds>/rules.json (prints the definitions first)
	$(require_ds)
	$(ssd_check)
	uv run python -m ml.rules_baseline --ds $(DS)

train: ## XGBoost: 2 variants x 5 seeds, MLflow, champion, thresholds, drift baseline (needs make up)
	$(require_ds)
	$(ssd_check)
	uv run python -m ml.train --ds $(DS)

eval: ## final evaluation; reads the test split, so it needs FINAL=1 (logs the access)
	$(require_ds)
	$(ssd_check)
	uv run python -m eval.model_eval --ds $(DS) $(if $(filter 1,$(FINAL)),--final,)

# ------------------------------------------------------------------ ingestion (M03)
# replay: lake rows -> two banks' records on bank_a.raw / bank_b.raw. Give a pace: SPEEDUP=1440 (a day
# per minute), RATE=<msgs/s> or ASAP=1. FROM/TO are UTC dates, half open (FROM=2022-09-01 TO=2022-09-02
# is one day); BANK=A|B shards one bank; DRY=1 renders without Kafka; PREFIX= writes to scratch topics.
replay_pace = $(if $(SPEEDUP),--speedup $(SPEEDUP),$(if $(RATE),--rate $(RATE),$(if $(filter 1,$(ASAP)),--asap)))
replay: ## replay the lake as the banks' native records (SPEEDUP= | RATE= | ASAP=1; FROM= TO= BANK= DRY=1; OWNERS=3 adds Bank C, M10)
	$(require_ds)
	$(ssd_check)
	$(if $(replay_pace),,$(error give a pace: SPEEDUP=1440, RATE=5000 or ASAP=1))
	uv run python -m stream.replayer.replayer --ds $(DS) $(replay_pace) \
		$(if $(FROM),--from $(FROM)) $(if $(TO),--to $(TO)) $(if $(BANK),--bank $(BANK)) $(if $(OWNERS),--owners $(OWNERS)) \
		$(if $(filter 1,$(DRY)),--dry-run) $(if $(PREFIX),--topic-prefix $(PREFIX)) $(if $(RUN),--run $(RUN))

connectors: ## start every registered bank's connector (config/banks.yaml) as a compose service (run make up and make topics first; rebuilds the image)
	$(COMPOSE) --profile core --profile apps up -d --build --wait $(shell uv run python -m stream.banks services)

register-schemas: ## register contracts/canonical_tx.avsc as tx.canonical-value (BACKWARD; idempotent; needs make up)
	uv run python -m stream.connectors.registry register

connector-local: ## one connector as a host process, own group local-connector-<bank>: make connector-local BANK=A [IDLE=10]
	$(if $(BANK),,$(error BANK is required, e.g. make $@ BANK=A))
	uv run python -m stream.connectors.run --bank $(BANK) --group $(PREFIX)local-connector-$(shell echo $(BANK) | tr A-Z a-z) $(if $(IDLE),--idle-exit $(IDLE)) $(if $(PREFIX),--topic-prefix $(PREFIX))

ingest-bench: ## stage costs and msgs/s per connector process -> results/M03/<ds>/ingest_bench.json (needs make up, SSD)
	$(require_ds)
	$(ssd_check)
	uv run python -m eval.run_measured --label ingest_bench --out results/M03/$(DS)/run_ingest_bench.json -- \
		uv run python -m stream.connectors.bench --ds $(DS)

onboard-check: ## dry-run a bank's mapping on a sample file, no Kafka: make onboard-check BANK=b SAMPLE=<file> [HEADER=1 if its first line is a header row]
	$(if $(BANK),,$(error BANK is required, e.g. make $@ BANK=b SAMPLE=tests/fixtures/bank_b_sample.jsonl))
	$(if $(SAMPLE),,$(error SAMPLE is required, e.g. make $@ BANK=b SAMPLE=tests/fixtures/bank_b_sample.jsonl))
	uv run python -m stream.connectors.onboard_check --bank $(BANK) --sample $(SAMPLE) $(if $(HEADER),--skip-header) $(if $(JSON),--json $(JSON))

bank-c-sample: ## M10: 1,000 rows of one test day as Bank C writes them -> data/samples/bank_c_sample.csv (needs make up, SSD; prints quirk counts only)
	$(ssd_check)
	uv run python -m ops.bank_c_sample --ds $(or $(DS),hi_small)

budget-threshold: ## M10: budget-rule thresholds under the OWNERS=3 split from the champion's validation scores, no retrain: make budget-threshold [BANK=C] OWNERS=3 DS=hi_small (needs make up, SSD)
	$(ssd_check)
	uv run python -m ops.budget_threshold --ds $(or $(DS),hi_small) --owners $(or $(OWNERS),3) $(if $(BANK),--bank $(BANK))

study-seed: ## M10: build the triage-study database aml_m10_study from saved M06 drafts, R=3|4|5 reviewers [RECREATE=1] (needs make up; no model call)
	$(if $(R),,$(error R is required: make $@ R=5))
	uv run python -m eval.m10_study seed --reviewers $(R) $(if $(DB),--db $(DB)) $(if $(RECREATE),--recreate)

study-reset: ## M10: clear one reviewer's session so they can start again: make study-reset R=R2 [DB=]
	$(if $(R),,$(error R is required, e.g. make $@ R=R2))
	uv run python -m eval.m10_study reset --reviewer $(R) $(if $(DB),--db $(DB))

triage-export: ## M10: decisions -> results/M10/triage_raw.csv (anonymized: reviewer code, case code, mode, seconds, decision, correct, Likert) [DB=]
	uv run python -m eval.m10_study export $(if $(DB),--db $(DB)) $(if $(OUT),--out $(OUT))

triage-summary: ## M10: results/M10/triage_raw.csv -> results/M10/triage_summary.json (medians and counts with n; records the protocol commit)
	uv run python -m eval.m10_study summary $(if $(DB),--db $(DB)) $(if $(CSV),--csv $(CSV)) $(if $(OUT),--out $(OUT))

parity: ## Spark vs Flink parity of the feature vectors -> results/M04/<ds>/parity.json (needs up, SSD, flink-build; stop the compose connectors)
	$(require_ds)
	$(ssd_check)
	uv run python tests/parity/run_parity.py --ds $(DS) $(if $(PACING),--pacing $(PACING)) $(if $(IDLE_ABLATION),--idleness-ablation-ms $(IDLE_ABLATION))

restart-test: ## kill the TaskManager mid-job, 5 EOS runs + ALO -> results/M04/<ds>/restart.json (same needs as parity)
	$(require_ds)
	$(ssd_check)
	uv run python tests/parity/run_restart.py --ds $(DS) $(if $(PACING),--pacing $(PACING)) $(if $(RUNS),--runs $(RUNS))

latency-table: ## P2-B01: results/V2/b01/<RUN>/latency.parquet, one row per tx.scores record (RUN= [PREFIX= DB=]; needs make up and a finished run's topics)
	@test -n "$(RUN)" || { echo "usage: make latency-table RUN=<id> [PREFIX=<topic prefix> DB=<alerts database>]" >&2; exit 2; }
	uv run python -m ops.latency_table --run $(RUN) $(if $(PREFIX),--prefix $(PREFIX)) $(if $(DB),--db $(DB))

latency-fit: ## P2-B01: model error and the two unpredicted gaps -> results/V2/b01/<RUN>/latency_fit.json (RUN=; needs latency-table first)
	@test -n "$(RUN)" || { echo "usage: make latency-fit RUN=<id>" >&2; exit 2; }
	uv run python -m ops.latency_fit --run $(RUN)

accounting: ## P2-B01: per-partition record accounting -> results/V2/b01/<RUN>/accounting.json (RUN=; reads accounting_inputs.json; conservation is OWNER: human)
	@test -n "$(RUN)" || { echo "usage: make accounting RUN=<id>" >&2; exit 2; }
	uv run python -m ops.accounting --run $(RUN)

flink-build: ## build the Flink feature job's fat jar (skips the human-tagged tests; see the pom)
	mvn -B -f stream/flink-features/pom.xml package

flink-deploy: ## submit the job: MODE=eos|alo [CKPT=5s BOUNDED=1 PREFIX= OUT_PREFIX= IDLE= OOO= RUN=] (needs make up and flink-build)
	$(if $(MODE),,$(error MODE=eos|alo is required, e.g. make $@ MODE=eos CKPT=5s))
	uv run python -m ops.flink_job deploy --mode $(MODE) --ckpt $(or $(CKPT),5s) \
		$(if $(filter 1,$(BOUNDED)),--bounded) $(if $(PREFIX),--topic-prefix $(PREFIX)) \
		$(if $(OUT_PREFIX),--output-prefix $(OUT_PREFIX)) $(if $(IDLE),--idleness-ms $(IDLE)) \
		$(if $(OOO),--ooo-ms $(OOO)) $(if $(RUN),--run-id $(RUN))

flink-stop: ## stop the feature job with a savepoint and --drain (a BOUNDED job needs no stop: it finishes)
	uv run python -m ops.flink_job stop

flink-test: ## ALL Flink job tests incl. the human-tagged ones (red until the human-owned bodies are written)
	mvn -B -f stream/flink-features/pom.xml verify -DexcludedGroups=
apps: ## scorer + alert service as host processes (provenance gate first; needs make up, topics, seed-thresholds)
	uv run python -m ops.apps start $(if $(PREFIX),--prefix $(PREFIX))

apps-stop: ## stop the scorer and the alert service
	uv run python -m ops.apps stop

seed-thresholds: ## copy config/thresholds_hi_small.yaml into bank_thresholds once (MODE=f1_optimal|budget; FILE=<same shape> VERSION=<label>; as aml_service)
	uv run python -m services.common.thresholds seed --ds hi_small --mode $(or $(MODE),f1_optimal) $(if $(FILE),--file $(FILE)) $(if $(VERSION),--version $(VERSION))

latency-matrix: ## M5 T5: latency per Flink mode, checkpoint and offered rate -> results/M05/<ds>/latency_matrix.json (needs make up, SSD, flink-build, local_bench.json)
	$(require_ds)
	$(ssd_check)
	uv run python -m eval.m05_latency_matrix --ds $(DS) $(if $(CELLS),--cells $(CELLS))
agent: ## M6 draft worker (config/agent.yaml `enabled: false` by default; the PAID API is called only with SPEND=1) [DB= WORKERS=]
	uv run python -m services.agent.worker $(if $(DB),--db $(DB)) $(if $(WORKERS),--workers $(WORKERS)) $(if $(SPEND),--spend)

agent-cases: ## M6 step 9: score the test period offline into the case database aml_m06_<ds> (needs make up, the SSD; logs a test-period read) [SPLIT=val] [RECREATE=1]
	$(require_ds)
	$(ssd_check)
	uv run python -m eval.m06_populate_cases --ds $(DS) $(if $(SPLIT),--split $(SPLIT)) $(if $(RECREATE),--recreate)

agent-truth: ## M6 step 9: eval-only ground truth of those cases -> results/M06/<ds>/case_truth.json (logs a test-period read) [SPLIT=val]
	$(require_ds)
	$(ssd_check)
	uv run python -m eval.m06_case_truth --ds $(DS) $(if $(SPLIT),--split $(SPLIT))

agent-eval: ## M6 eval on the TEST period: STEP=prepare|price|run|score|render (run is the PAID one: SPEND=1, ceiling MAX_USD=15; needs make up, the SSD, the key in the environment)
	$(require_ds)
	$(ssd_check)
	uv run python -m eval.agent_eval $(or $(STEP),price) --ds $(DS) $(if $(SPEND),--spend) $(if $(MAX_USD),--max-usd $(MAX_USD))
retrain: ## M7: training set as of AS_OF -> challenger -> gate [DB= TEST_ACCESS=1 DRY=1 = gate preview only; a model version is still registered] (needs make up, the SSD, a clean tree)
	$(ssd_check)
	@test -n "$(AS_OF)" || { echo "usage: make retrain AS_OF=2022-09-08 [DB=aml_m07_hi_small] [TEST_ACCESS=1] [DRY=1]" >&2; exit 2; }
	uv run python -m ops.nightly --ds $(or $(DS),hi_small) --as-of "$(AS_OF)" $(if $(DB),--db $(DB),) $(if $(filter 1,$(TEST_ACCESS)),--test-access,) $(if $(filter 1,$(DRY)),--dry-run,)
api: ## M10: the review API on 127.0.0.1:$(or $(PORT),8000) as aml_api (make up first): make api [DB=aml_m10_study] [PORT=]
	uv run python -m services.api.main $(if $(DB),--db $(DB)) $(if $(PORT),--port $(PORT))

ui: ## M10: the review UI dev server on 127.0.0.1:5173, proxying /api to the API (make api first): open http://localhost:5173/?mode=assisted
	cd web && npm install --no-audit --no-fund && npm run dev -- --host 127.0.0.1

golden-run: ## M8: the no-fault reference run, cached in results/M08/golden/ (FORCE=1 recomputes; SPEEDUP= default 600; needs make up-all, the SSD, flink-build, a pinned model)
	$(ssd_check)
	uv run python -m ops.reconcile golden $(if $(filter 1,$(FORCE)),--force) $(if $(SPEEDUP),--speedup $(SPEEDUP))

chaos: ## M8: RUNS=20 fault runs (needs golden-run first), each ~5 min: results/M08/run_<i>/{faults,reconcile}.json + summary.json
	$(ssd_check)
	@test -n "$(RUNS)" || { echo "usage: make chaos RUNS=20 [FIRST=1 DURATION=300 FAULTS=4 SPEEDUP=600]" >&2; exit 2; }
	@test -f results/M08/golden/expected.json || { echo "no cached golden run: make golden-run first" >&2; exit 2; }
	@failed=0; i=$(or $(FIRST),1); last=$$(( $(or $(FIRST),1) + $(RUNS) - 1 )); \
	while [ $$i -le $$last ]; do \
		uv run python -m ops.fault_injection --run $$i --duration $(or $(DURATION),300) --faults $(or $(FAULTS),4) $(if $(SPEEDUP),--speedup $(SPEEDUP)) --seed $$i || failed=$$((failed + 1)); \
		i=$$((i + 1)); \
	done; \
	uv run python -m ops.reconcile summarize; \
	echo "chaos: $$failed run(s) did not pass (see results/M08/summary.json)"; test $$failed -eq 0

reconcile: ## M8: re-summarize results/M08/run_*/reconcile.json into results/M08/summary.json
	uv run python -m ops.reconcile summarize

drift-experiment: ## M8 v2: PHASE=false-alarm (default; unshifted replay -> results/M08/drift/<day>.json + drift_false_alarm.json) | PHASE=shift SHIFT="bank=bank_b,from_day=2022-09-09,kind=amount_scale,factor=3" (-> drift_shift_run_f<factor>.json) | PHASE=report (false-alarm check + the factor sweep drift_shift_run_f*.json -> drift_experiment.json)
	$(ssd_check)
	uv run python -m ops.drift_experiment $(or $(PHASE),false-alarm) $(if $(SHIFT),--shift "$(SHIFT)") $(if $(SPEEDUP),--speedup $(SPEEDUP))
results: ## docs/results.md and the README table from results/**/*.json (idempotent; TBD where nothing is measured)
	uv run python -m tools.render_results
demo: ## M11: HI-Small from a clean clone to alerts + the review UI, timed per stage (DEMO_LLM=1 adds capped live drafting; results/M11/demo_timing.json)
	uv run python -m ops.demo run $(if $(NO_SERVE),--no-serve)
demo-stop: ## M11: stop what `make demo` started (API, UI, scorer, alert service, Flink job); the docker stack stays up
	uv run python -m ops.demo stop
demo-full: ## M11: the demo plus every HI-Small evaluation from scratch (eval, parity, restart, latency, chaos); hours, see docs/demo.md
	uv run python -m ops.demo full
teardown-check: ## [AWS, read-only] nothing of the scale stack (tag stack=scale) is left, and what blocks deleting the VPC; must say CLEAN. Other stacks are listed as kept with their monthly cost. STACK=glue|bootstrap|all judges those instead
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale teardown-check --stack $(or $(STACK),scale)

# ------------------------------------------------- cloud-* (AWS; each one needs your approval)
TF_BOOTSTRAP := infra/terraform/bootstrap

# Never -auto-approve (CLAUDE.md rule 5): terraform shows the plan and waits for you to type yes.
#   - stdin must be a terminal, which stops a plain `yes | make cloud-bootstrap`
#   - TF_CLI_ARGS* are scrubbed, so an environment variable cannot add the auto-approve flag
# These are guards against accidents, not a security boundary: a pseudo-terminal fed by a pipe
# (`yes | script -q /dev/null make ...`) would still get through. The ask rule for make cloud-*
# in .claude/settings.json is the real gate for Claude Code.
cloud-bootstrap: ## [AWS] create the state bucket + budgets; asks you to type yes
	@test -f $(TF_BOOTSTRAP)/terraform.tfvars || { echo "create $(TF_BOOTSTRAP)/terraform.tfvars from terraform.tfvars.example first" >&2; exit 2; }
	@[ -t 0 ] || { echo "cloud-bootstrap needs an interactive terminal to type 'yes' (stdin is not a TTY): run it in your own terminal" >&2; exit 2; }
	env -u TF_CLI_ARGS -u TF_CLI_ARGS_init terraform -chdir=$(TF_BOOTSTRAP) init -input=false
	env -u TF_CLI_ARGS -u TF_CLI_ARGS_apply terraform -chdir=$(TF_BOOTSTRAP) apply

# ---- the Glue stage (M09 5b): infra/terraform/glue. Same guards as cloud-bootstrap (rule 5).
TF_GLUE := infra/terraform/glue
AML_AWS_PROFILE ?= stream-aml
# The state bucket comes from the bootstrap root's local state, or from the environment. Lazy: only
# read when a target below uses it.
TF_STATE_BUCKET ?= $(shell terraform -chdir=$(TF_BOOTSTRAP) output -raw state_bucket 2>/dev/null)
tf_glue_guard = @test -f $(TF_GLUE)/terraform.tfvars || { echo "create $(TF_GLUE)/terraform.tfvars with expected_account_id first (see $(TF_GLUE)/README.md)" >&2; exit 2; } ; \
	[ -t 0 ] || { echo "needs an interactive terminal to type 'yes' (stdin is not a TTY): run it in your own terminal" >&2; exit 2; } ; \
	test -n "$(TF_STATE_BUCKET)" || { echo "state bucket unknown: run make cloud-bootstrap first, or set TF_STATE_BUCKET=" >&2; exit 2; }
tf_glue_init = env -u TF_CLI_ARGS -u TF_CLI_ARGS_init AWS_PROFILE=$(AML_AWS_PROFILE) terraform -chdir=$(TF_GLUE) init -input=false -backend-config="bucket=$(TF_STATE_BUCKET)"

# The data files the jobs read, shipped to the driver as Glue --extra-files (flat: the basename is
# the name in the job's working directory; features/config_path.py looks them up that way).
GLUE_CONFIG_FILES := features/spec.yaml features/fx_rates.yaml features/feature_names_v1.txt connectors/banks/bank_a.yaml

cloud-glue-package: ## local, free: zip batch/ features/ connectors/banks/ from git HEAD, plus the 4 config files, for the Glue jobs
	@git diff --quiet HEAD -- batch features connectors || { echo "batch/ features/ or connectors/ has uncommitted changes: the zip is built from HEAD, commit first" >&2; exit 2; }
	@mkdir -p $(TF_GLUE)/build/config
	git archive --format=zip -o $(TF_GLUE)/build/aml_code.zip HEAD batch features connectors/banks
	@for f in $(GLUE_CONFIG_FILES); do git show HEAD:$$f > $(TF_GLUE)/build/config/$$(basename $$f) || exit 1; done

cloud-glue-up: cloud-glue-package ## [AWS] apply infra/terraform/glue (bucket, role, databases, jobs, Athena); asks you to type yes
	$(tf_glue_guard)
	$(tf_glue_init)
	env -u TF_CLI_ARGS -u TF_CLI_ARGS_apply AWS_PROFILE=$(AML_AWS_PROFILE) terraform -chdir=$(TF_GLUE) apply

cloud-glue-run: ## [AWS, BILLS] start a Glue job run and wait: make cloud-glue-run JOB=csv_to_iceberg|features DS=hi_small|hi_large
	@test -n "$(JOB)" -a -n "$(DS)" || { echo "usage: make cloud-glue-run JOB=csv_to_iceberg|features DS=hi_small|hi_large" >&2; exit 2; }
	@[ -t 0 ] || { echo "needs an interactive terminal to type 'yes' (stdin is not a TTY)" >&2; exit 2; }
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_glue run --job $(JOB) --ds $(DS)

cloud-glue-validate: ## [AWS, BILLS] Athena row + laundering counts vs the local run: make cloud-glue-validate DS=hi_small|hi_large
	@test -n "$(DS)" || { echo "usage: make cloud-glue-validate DS=hi_small|hi_large" >&2; exit 2; }
	@[ -t 0 ] || { echo "needs an interactive terminal to type 'yes' (stdin is not a TTY)" >&2; exit 2; }
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_glue validate --ds $(DS)

cloud-glue-spotcheck: ## [AWS, BILLS] 1,000-row spot check of features_tx against the oracle through Athena (M09 A5): make cloud-glue-spotcheck DS=hi_large
	@test -n "$(DS)" || { echo "usage: make cloud-glue-spotcheck DS=hi_large" >&2; exit 2; }
	@[ -t 0 ] || { echo "needs an interactive terminal to type 'yes' (stdin is not a TTY)" >&2; exit 2; }
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m eval.m09_spot_check --ds $(DS)

cloud-glue-down: ## [AWS] tear down infra/terraform/glue INCLUDING the warehouse in the bucket; asks you to type yes
	$(tf_glue_guard)
	@# the teardown evaluates filemd5() of the code zip and the config files even though it removes them: empty placeholders are enough
	@test -f $(TF_GLUE)/build/aml_code.zip || { mkdir -p $(TF_GLUE)/build; : > $(TF_GLUE)/build/aml_code.zip; }
	@mkdir -p $(TF_GLUE)/build/config; for f in $(GLUE_CONFIG_FILES); do test -f $(TF_GLUE)/build/config/$$(basename $$f) || : > $(TF_GLUE)/build/config/$$(basename $$f); done
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_glue running
	$(tf_glue_init)
	env -u TF_CLI_ARGS -u TF_CLI_ARGS_destroy AWS_PROFILE=$(AML_AWS_PROFILE) terraform -chdir=$(TF_GLUE) destroy

# ---- the EKS scale replay (M09 Part B): infra/terraform/envs/scale + infra/helm. Every target here
# calls AWS, bills, prints a banner and asks for `yes` (CLAUDE.md rule 5); nothing has been run yet.
TF_SCALE := infra/terraform/envs/scale
# PROFILE= is the short form the runbook uses: make cloud-up PROFILE=none
NODE_PROFILE ?= $(or $(PROFILE),min12)
cloud_scale_guard = @[ -t 0 ] || { echo "needs an interactive terminal to type 'yes' (stdin is not a TTY): run it in your own terminal" >&2; exit 2; }
tf_scale_init = env -u TF_CLI_ARGS -u TF_CLI_ARGS_init AWS_PROFILE=$(AML_AWS_PROFILE) terraform -chdir=$(TF_SCALE) init -input=false -backend-config="bucket=$(TF_STATE_BUCKET)" -backend-config="profile=$(AML_AWS_PROFILE)"
# the Helm charts must not make an AWS load balancer (rule 5): checked before anything is applied
no_lb_guard = @! grep -rIEn "type: *(LoadBalancer|NodePort)" infra/helm 2>/dev/null | grep -v "^[^:]*:[0-9]*: *\#" || { echo "a chart asks for Service type LoadBalancer or NodePort (CLAUDE.md rule 5)" >&2; exit 2; }

# Python on this machine needs awscrt to use an `aws login` profile (D84). Not a prerequisite of
# cloud-down or teardown-check: a teardown must never be blocked by a dependency check.
guard-crt: ## fail now, not halfway, if this machine's Python cannot use an `aws login` profile (needs the `cloud` group: uv sync)
	@uv run python -m ops.aws_crt

# ------------------------------------------------- M12: SageMaker (D90). stack=sagemaker; cloud-* need your approval
TF_SM := infra/terraform/sagemaker
tf_sm_guard = @test -f $(TF_SM)/terraform.tfvars || { echo "create $(TF_SM)/terraform.tfvars with expected_account_id first" >&2; exit 2; } ; \
	[ -t 0 ] || { echo "needs an interactive terminal to type 'yes' (stdin is not a TTY): run it in your own terminal" >&2; exit 2; } ; \
	test -n "$(TF_STATE_BUCKET)" || { echo "state bucket unknown: run make cloud-bootstrap first, or set TF_STATE_BUCKET=" >&2; exit 2; }
tf_sm_init = env -u TF_CLI_ARGS -u TF_CLI_ARGS_init AWS_PROFILE=$(AML_AWS_PROFILE) terraform -chdir=$(TF_SM) init -input=false -backend-config="bucket=$(TF_STATE_BUCKET)"

sagemaker-export: ## M12, local and free: HI-Medium train (burn-in applied) and val -> Parquet parts under $(AML_DATA_ROOT)/tmp/m12 (the TEST split is never exported; needs the SSD and make up)
	$(ssd_check)
	uv run python -m ops.sagemaker_job export

sagemaker-plan: ## M12, free: print the training and scoring job requests (create nothing)
	uv run python -m ops.sagemaker_job plan-train $(if $(INSTANCE),--instance $(INSTANCE)) $(if $(NTHREAD),--nthread $(NTHREAD))
	uv run python -m ops.sagemaker_job plan-score $(if $(TRIAL),--trial)

sagemaker-match: ## M12 step 4, local: SageMaker model vs the local HI-Medium champion on the 6,380,410 validation rows (needs make up, the SSD, make cloud-sagemaker-train first)
	$(ssd_check)
	uv run python -m eval.m12_match

m13-search: ## M13 (D95), local, $0: 40 Optuna trials on HI-Medium validation PR-AUC -> results/M13/hi_medium/tuning.json (hours; resumable; needs the SSD)
	$(ssd_check)
	uv run python -m eval.m13_tuning search

m13-confirm: ## M13 (D95), local, $0: the best trial's settings x seeds 0-4 against the M02 unweighted baseline -> confirm.json
	$(ssd_check)
	uv run python -m eval.m13_tuning confirm

m13-t-thresholds: ## M13 (D96), local: T's own per-bank thresholds on its HI-Medium validation scores (no test row)
	$(ssd_check)
	uv run python -m eval.m13_t_eval thresholds

m13-t-final: ## M13 (D96), local: T's ONE HI-Medium test read, through the eval/model_eval.py gate (clean tree required)
	$(ssd_check)
	uv run python -m eval.m13_t_eval final

m13-t-export: ## M13 (D96), local: T's model file + report.json under var/m13/model_T for the scoring job
	uv run python -m eval.m13_t_eval export

cloud-sagemaker-score-t: ## [AWS, BILLS] score ALL of HI-Large with T alone (D96); TRIAL=1 scores one file per instance first
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.sagemaker_job score --only-t $(if $(TRIAL),--trial)

cloud-sagemaker-fetch-t: ## [AWS, read only] download T's scores (TRIAL=1: the trial's) and check the row count against the lake
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.sagemaker_job fetch-scores --only-t $(if $(TRIAL),--trial)

m13-t-eval: ## M13 (D96), local, $0: T on HI-Large (T1, T2, tail-free, R5, all rows) next to L and S, with the labels already in var/m12/labels (no new read)
	uv run python -m eval.m13_cross_eval

sagemaker-export-champion: ## M12 (D93), local: save the HI-Medium champion L as a model file for the scoring job (needs make up)
	uv run python -m ops.sagemaker_job export-champion

sagemaker-diagnose: ## M12 (after D92), local and read-only: why S differs from L -> results/M12/hi_medium/match_diagnosis.json (needs make up, docker, AWS read)
	$(ssd_check)
	AWS_PROFILE=stream-aml uv run python -m eval.m12_diagnose

sagemaker-s-thresholds: ## M12 (D93), local: S's own per-bank thresholds on its HI-Medium validation scores (no test row)
	$(ssd_check)
	uv run python -m eval.m12_s_eval thresholds

sagemaker-s-final: ## M12 (D93), local: S's ONE HI-Medium test read, through the eval/model_eval.py gate (clean tree required)
	$(ssd_check)
	uv run python -m eval.m12_s_eval final

cloud-sagemaker-up: ## [AWS] apply infra/terraform/sagemaker (bucket with a 7-day lifecycle, execution role, two log groups); asks you to type yes
	$(tf_sm_guard)
	$(tf_sm_init)
	env -u TF_CLI_ARGS -u TF_CLI_ARGS_apply AWS_PROFILE=$(AML_AWS_PROFILE) terraform -chdir=$(TF_SM) apply

cloud-sagemaker-upload: ## [AWS] HI-Medium train + val Parquet and the job scripts -> the bucket (run make sagemaker-export first; TEST is never uploaded)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.sagemaker_job upload

cloud-sagemaker-train: ## [AWS, BILLS] train the HI-Medium champion recipe on SageMaker, download the model: make cloud-sagemaker-train [INSTANCE=ml.g6.12xlarge NTHREAD=12]
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.sagemaker_job train $(if $(INSTANCE),--instance $(INSTANCE)) $(if $(NTHREAD),--nthread $(NTHREAD))

cloud-sagemaker-score-large: ## [AWS, BILLS] score ALL of HI-Large (features from the Glue warehouse) with the model; TRIAL=1 scores one file per instance first
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.sagemaker_job score $(if $(TRIAL),--trial)

cloud-sagemaker-eval: ## [AWS, cents] download the scores, read the HI-Large labels once (Athena UNLOAD), evaluate (T1, T2, tail-free, R5) -> results/M12/hi_large/cross_eval.json
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.sagemaker_job fetch-scores
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.sagemaker_job labels
	uv run python -m eval.m12_cross_eval

cloud-sagemaker-down: ## [AWS] tear down infra/terraform/sagemaker INCLUDING the bucket's contents; asks you to type yes (results are in results/M12 by then)
	$(tf_sm_guard)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.sagemaker_job idle-check
	$(tf_sm_init)
	env -u TF_CLI_ARGS -u TF_CLI_ARGS_destroy AWS_PROFILE=$(AML_AWS_PROFILE) terraform -chdir=$(TF_SM) destroy

cloud-preflight: guard-crt ## [AWS, read-only] does the node profile fit the vCPU quota next to what is running? make cloud-preflight [PROFILE=none|min12|q16|full24]
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale preflight --profile $(NODE_PROFILE)

cloud-up: cloud-preflight ## [AWS, BILLS] create the EKS cluster: make cloud-up [PROFILE=none|min12|q16|full24]; banner, yes, then terraform's own plan and yes
	$(cloud_scale_guard)
	@test -f $(TF_SCALE)/terraform.tfvars || { echo "create $(TF_SCALE)/terraform.tfvars first (see $(TF_SCALE)/README.md)" >&2; exit 2; }
	@test -n "$(TF_STATE_BUCKET)" || { echo "state bucket unknown: run make cloud-bootstrap first, or set TF_STATE_BUCKET=" >&2; exit 2; }
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale guard-up --profile $(NODE_PROFILE)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale guard-admin --profile $(NODE_PROFILE)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale banner up --profile $(NODE_PROFILE)
	$(tf_scale_init)
	env -u TF_CLI_ARGS -u TF_CLI_ARGS_apply AWS_PROFILE=$(AML_AWS_PROFILE) terraform -chdir=$(TF_SCALE) apply -var node_profile=$(NODE_PROFILE)

cloud-replayer-readcheck: guard-crt ## [AWS, read-only] read 1,000 rows of aml_<ds>.raw_transactions through the Glue catalog from this machine: make cloud-replayer-readcheck [DS=hi_small]
	$(cloud_scale_guard)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale banner readcheck
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m stream.replayer.readcheck --ds $(or $(DS),hi_small) --rows 1000

cloud-model-publish: ## [AWS, BILLS] register champion v3 and its attestation in the cluster's MLflow (needs cloud-deploy, the local stack, and results/M05/hi_small/attestation.json)
	$(cloud_scale_guard)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale banner model-publish
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.model_publish --target eks

cloud-images-build: ## LOCAL, free, no AWS call: build the images of infra/docker/images.yaml for linux/amd64 (buildx), tag = HEAD's full SHA; run it BEFORE cloud-up (needs a clean tree)
	uv run python -m ops.cloud_scale images-build

cloud-images: ## [AWS] push the images cloud-images-build made at HEAD to ECR (builds nothing; needs a clean tree, make cloud-up and make cloud-images-build at this HEAD)
	$(cloud_scale_guard)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale banner images --profile $(NODE_PROFILE)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale images-push

cloud-deploy: ## [AWS, BILLS] helm-install every release of infra/helm/releases.yaml; refuses unless ECR holds HEAD's SHA for every image
	$(cloud_scale_guard)
	$(no_lb_guard)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale banner deploy --profile $(NODE_PROFILE)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale deploy

cloud-throughput: ## [AWS, BILLS] OPTIONAL: replay at 3000, 6000, 10000 msg/s (a fresh day each) and stop at the first rate where tx.canonical lag grows -> results/M14/eks_throughput.json (needs `make cloud-port-forward ONLY=prometheus`): make cloud-throughput [RATES=3000,6000,10000] [DURATION=90] [BUDGET=30]
	$(cloud_scale_guard)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale banner replay --profile $(NODE_PROFILE)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.throughput --target eks $(if $(RATES),--rates $(RATES)) $(if $(DURATION),--seconds $(DURATION)) $(if $(BUDGET),--budget-minutes $(BUDGET))

kind-throughput: ## free: the same on the local kind cluster (a rehearsal; needs `make kind-port-forward ONLY=prometheus`): make kind-throughput [RATES=500] [DURATION=60]
	uv run python -m ops.throughput --target kind --rates $(or $(RATES),500) --seconds $(or $(DURATION),60) --budget-minutes 20

cloud-replay: ## [AWS, BILLS] start the replayer Jobs on the running cluster: make cloud-replay [SETS="dataset=hi_small pacing.mode=rate pacing.value=3000 from=2022-09-05"]
	$(cloud_scale_guard)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale banner replay --profile $(NODE_PROFILE)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale replay $(foreach s,$(SETS),--set $(s))

cloud-report: ## [AWS, read-only] wait until the pipeline has drained, then compare the cluster with the local run and write results/M09/eks_session_a.json (PASS/FAIL): make cloud-report [RUN=<replay run id>] [TIMEOUT=3600]
	$(cloud_scale_guard)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale banner report --profile $(NODE_PROFILE)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_report $(if $(RUN),--run $(RUN)) $(if $(TIMEOUT),--timeout $(TIMEOUT))

# ---- M14: the draft worker's key and the way into the ClusterIP services
cloud-llm-secret: ## [AWS] put AML_ANTHROPIC_API_KEY from THIS shell into the cluster as Secret anthropic-api-key (sent on stdin, never written anywhere); the draft worker starts once it exists, budget $0.50 per session
	$(cloud_scale_guard)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale banner llm-secret
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.llm_secret --target eks

cloud-port-forward: ## [AWS, read only] forward the review UI (18080), API (18000), Grafana (13000) and the Flink UI (18082) of the EKS cluster to 127.0.0.1; Ctrl-C stops: make cloud-port-forward [ONLY=ui,api]
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.port_forward --target eks $(if $(ONLY),--only $(ONLY))

kind-llm-secret: ## free: the same Secret on the local kind cluster (AML_ANTHROPIC_API_KEY from this shell, sent on stdin)
	uv run python -m ops.llm_secret --target kind

kind-port-forward: ## free: the same four forwards to the local kind cluster
	uv run python -m ops.port_forward --target kind $(if $(ONLY),--only $(ONLY))

# ---- the free rehearsal: a kind cluster on this machine, no AWS call (ops/kind_rehearsal.py)
kind-rehearsal: ## free: the whole chain on a local kind cluster, hi_small slice vs the local run: make kind-rehearsal [STEP=all|up|images|deploy|publish|replay|report|down] (needs make up, the SSD; stops the local Flink and Redpanda meanwhile)
	uv run python -m ops.kind_rehearsal $(or $(STEP),all) $(if $(filter-out down,$(or $(STEP),all)),--free-memory)

cloud-down: ## [AWS] make cloud-down [PROFILE=<the applied one>]: helm uninstall, wait until PVCs and EBS volumes are gone (fail closed), then terraform destroy; then run make teardown-check
	$(cloud_scale_guard)
	@test -n "$(TF_STATE_BUCKET)" || { echo "state bucket unknown: run make cloud-bootstrap first, or set TF_STATE_BUCKET=" >&2; exit 2; }
	$(tf_scale_init)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale guard-down --profile $(NODE_PROFILE)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale banner down --profile $(NODE_PROFILE)
	AWS_PROFILE=$(AML_AWS_PROFILE) uv run python -m ops.cloud_scale uninstall
	env -u TF_CLI_ARGS -u TF_CLI_ARGS_destroy AWS_PROFILE=$(AML_AWS_PROFILE) terraform -chdir=$(TF_SCALE) destroy -var node_profile=$(NODE_PROFILE)
