# Architecture

How the system fits together, which component ran where, and how the local (Docker Compose) and the EKS (Helm) deployments differ. Every statement comes from a file in this repository; the sources are named inline. Numbers come from [`results/`](../results/) or [`decisions.md`](decisions.md) only. Results pages: [`results.md`](results.md).

**Contents:** [Diagram](#the-system-in-one-diagram) · [One transaction's path](#one-transactions-path) · [Components](#components-and-where-each-one-ran) · [Kafka topics](#kafka-topics) · [Postgres tables](#postgres-tables) · [Compose vs EKS](#how-the-compose-and-eks-deployments-differ)

## The system in one diagram

```mermaid
flowchart LR
  LAKE[("Iceberg lake<br/>raw_transactions, features_tx")]

  subgraph banks["Three simulated banks: the replayer plays the customers"]
    RP["Replayer<br/>event-time pacing, no labels"]
    BA["bank_a.raw<br/>CSV line"]
    BB["bank_b.raw<br/>JSON"]
    BC["bank_c.raw<br/>semicolon CSV, Spanish field names"]
  end

  subgraph stream["Streaming system: Compose and host processes locally, Helm on kind and EKS"]
    CA["Connector A<br/>bank_a.yaml"]
    CB["Connector B<br/>bank_b.yaml"]
    CC["Connector C<br/>bank_c.yaml"]
    TC[("tx.canonical<br/>Avro, key sender_key")]
    DLQ[("tx.dlq")]
    FL["Flink job<br/>dedupe, legs, event-time features, join<br/>exactly-once sink"]
    TL[("tx.late")]
    TF[("tx.features")]
    SC["Scorer<br/>XGBoost champion + SHAP"]
    TS[("tx.scores")]
    AL["Alert service<br/>per-bank thresholds"]
    PG[("Postgres<br/>alerts, cases, case_jobs, drafts, audit_log<br/>row-level security")]
    AG["Draft worker<br/>evidence, Claude, validator"]
    API["Review API<br/>FastAPI, as aml_api"]
    UI["Review UI<br/>React"]
    DR["Drift monitor<br/>PSI"]
    MON["Prometheus and Grafana"]
  end

  subgraph ml["Model side: MLflow registry, training, batch"]
    TR["Train, tune, gate<br/>XGBoost, Optuna, MLflow alias champion"]
    BATCH["Batch<br/>Spark on Glue, SageMaker training and scoring"]
  end

  LAKE -->|"replay"| RP
  RP --> BA
  RP --> BB
  RP --> BC
  BA --> CA
  BB --> CB
  BC --> CC
  CA --> TC
  CB --> TC
  CC --> TC
  CA -.->|"bad records"| DLQ
  CB -.-> DLQ
  CC -.-> DLQ
  TC --> FL
  FL --> TF
  FL -.->|"late legs"| TL
  TF --> SC
  SC --> TS
  TS --> AL
  AL --> PG
  PG <--> AG
  LAKE -->|"evidence up to the alert time"| AG
  PG --> API
  API --> UI
  UI -->|"decisions"| API
  TF -.-> DR
  TS -.-> DR
  DR -.->|"audit rows"| PG
  CA -.->|"metrics"| MON
  FL -.-> MON
  SC -.-> MON
  AL -.-> MON
  DR -.-> MON
  LAKE --> TR
  PG -.->|"decisions, retrain by hand"| TR
  TR -->|"champion model"| SC
  LAKE --> BATCH
  BATCH -->|"model T"| TR
```

The streaming box is what ran on Docker Compose and host processes (local), on a local kind cluster and on Amazon EKS; the model side ran locally and, for the HI-Large work, on AWS Glue and SageMaker. The evidence for each component is in the [component table](#components-and-where-each-one-ran).

## One transaction's path

This paragraph is moved from the previous README. What was changed is listed under it.

**One transaction's path.** The replayer reads a lake row and writes it as the sending bank's own record: Bank A as a CSV line, Bank B as JSON, Bank C as a semicolon-separated CSV line with Spanish field names, each with its own field names, amount text and currency names. A config-driven connector maps it with that bank's YAML (no code per bank), turns money into integer minor units and USD cents, and writes an Avro record to its own range of `tx.canonical` partitions; anything that does not parse goes to `tx.dlq`. Flink splits the transaction into one leg per account, orders each account's legs by event time, computes the 85 features over 1-hour, 24-hour and 72-hour windows, joins the halves by `tx_id`, drops duplicates, and writes `tx.features` with exactly-once delivery. The scorer serves the champion model named by an MLflow alias (in the streaming system, model v3, trained on HI-Small), but only a version a provenance gate has attested, and writes a score with its top SHAP contributions. The alert service compares the score with the bank's threshold from Postgres and writes an alert, a case and an outbox job in one idempotent transaction (unique on `tx_id`). The draft worker builds the case's evidence from the lake (the neighbourhood up to the alert time, with account ids replaced by aliases), makes one structured Claude call (Claude Sonnet, the `sonnet_only` policy; if the validator rejects the draft there is one retry), and a deterministic validator rejects any transaction, account or amount that is not in the evidence. The analyst sees the case through the API as their own bank only (Postgres row-level security), decides, and the decision is audited; decisions can feed a retrain that is run by hand (there is no schedule, D72) behind a promotion gate. The maker-checker approval is a database contract (the `approvals` table and its constraints, exercised by `make test-rls`); no service or UI files approvals (loops 2 to 4 were cut, D72).

**What I changed in the moved paragraph** (nothing else was touched):

1. Two banks became three: Bank C's format (semicolon CSV, Spanish field names; `connectors/banks/bank_c.yaml`) was added next to A's and B's.
2. "model v3, trained on HI-Small" was added after the MLflow alias, from D83 (the gate attested v3) and `results/M05/hi_small/attestation.json`. The batch work uses a different model, T ([`models.md`](models.md)).
3. "One structured Claude call" now names the model policy (`sonnet_only`, D66) and the retry (D11; `results/M14/eks_session.json` and D105 record two first attempts that the validator rejected and the retry passed). The old text did not mention either.
4. The last sentence said decisions "feed a retrain, a promotion gate and a maker-checker approval". That overstated what runs: D72 cut loops 2 to 4 and the minimum closed loop is run by hand (`make retrain`), and no code in `services/`, `ml/`, `ops/` or `web/` inserts into `approvals` or `qa_samples` (found by search; they are exercised by `contracts/rls_isolation_test.sql`). The sentence now says that.

The manual's longer nine-step version of the path is in [`../manual/02_architecture_and_stack.md`](../manual/02_architecture_and_stack.md). Design reasons for each step: [`design_decisions.md`](design_decisions.md).

## Components and where each one ran

"Ran" is read from evidence, not from what the charts or the compose file could do. Evidence used, in this order of the columns:

- **Local:** `infra/compose/docker-compose.yml` (what is a compose service) and the Makefile (what is a host process). The local runs themselves are the M03 to M11 results, for example `results/M08/summary.json` (20 fault-injection runs) and `results/M11/demo_timing.json`.
- **kind:** `results/M14/kind_full.json` (its memory table lists the containers that ran, its `forwards` and `drafts` sections) and `results/M14/kind_rehearsal.json` (its `pods` list).
- **EKS:** `results/M14/eks_session.json` (its `pods` list, 2026-12-06, profile `min12`, status PASS) and, for the first cloud session, `results/M09/eks_session_a.json` (its `pods` list, 2026-12-04). Neither file has a list of Helm releases; the release list is [`infra/helm/releases.yaml`](../infra/helm/releases.yaml), and the pods above are what those releases produced.

| Component | Code path | Image in [`images.yaml`](../infra/docker/images.yaml) | Local (Docker Compose) | kind | EKS |
|---|---|---|---|---|---|
| Replayer (the simulated banks) | [`stream/replayer/`](../stream/replayer/) | `replayer` | host process, `make replay` (not in compose) | yes: Job `replay-...` Completed (`kind_rehearsal.json`) | yes: Job Completed in Session A and in the M14 session (`eks_session.json`, `replayer_jobs`) |
| Connectors A, B, C | [`stream/connectors/`](../stream/connectors/), [`connectors/banks/`](../connectors/banks/) | `connector` | yes: `connector-a`, `-b`, `-c` (profile `apps`, image tag `stream-aml/apps:local` built from the connector Dockerfile) | yes: `connector-a`, `-b`, `-c` Running | yes: `connector-a`, `-b`, `-c` Running (Session A had A and B only) |
| Kafka broker | none (upstream) | none | Redpanda `v26.3.1` (compose) | Strimzi operator and Kafka 4.2.2 in KRaft: pods `aml-dual-0`, entity operator, exporter Running | same, on EBS gp3 |
| Schema registry | none (upstream) | none | built into Redpanda (host port 18081) | `schema-registry` Running (`confluentinc/cp-schema-registry`) | same Pod Running |
| Flink feature job | [`stream/flink-features/`](../stream/flink-features/) | `flink-features` | yes: `flink-jobmanager`, `flink-taskmanager` (the stock `flink:1.20.5-java17` image with the jar mounted from `stream/flink-features/target`, not the `images.yaml` image) | yes: `features` and one TaskManager Running | yes: `features` and two TaskManagers Running; the Flink Kubernetes operator Pod too |
| Scorer | [`services/scorer/`](../services/scorer/) | `scorer` | host process, `make apps` (its docstring in `ops/apps.py` says the image is an M9 item) | yes: Running | yes: Running, after `cloud-model-publish` created the attestation ConfigMap (D105) |
| Alert service | [`services/alerts/`](../services/alerts/) | `alerts` | host process, `make apps` | yes: Running | yes: Running |
| Postgres | [`contracts/postgres_schema.sql`](../contracts/postgres_schema.sql) | none (`postgres:17.12`) | yes: `postgres` (profile `core`) | yes: `postgres-0` Running, `postgres-seed...` Completed | yes: `postgres-0` Running |
| MLflow | [`infra/docker/mlflow/`](../infra/docker/mlflow/), [`ml/`](../ml/) | `mlflow` | yes: `mlflow` (profile `ml`) | yes: Running | yes: Running |
| Draft worker (Claude) | [`services/agent/`](../services/agent/) | `agent` | host process, `make agent` (off in `config/agent.yaml`; paid only with `SPEND=1`) | yes: the Pod waited for its Secret in `kind_rehearsal.json` (`CreateContainerConfigError`); with the key it stored 17 drafts (`kind_full.json`, section `drafts`; D103) | yes: Running; 17 draft attempts over 15 cases (D105). Not in Session A |
| Review API | [`services/api/`](../services/api/) | `api` | host process, `make api` | yes: Running, forward answers (`kind_full.json`, `forwards`) | yes: Running. Not in Session A |
| Review UI | [`web/`](../web/) | `ui` | host process, `make ui` (Vite dev server) | yes: Running, forward answers | yes: Pod Running. What it showed on EKS is in the owner's screenshots, not in a results file (D105). Not in Session A |
| Drift monitor | [`services/drift/`](../services/drift/) | `drift` | host process (started by `ops/drift_experiment.py` and the chaos session; no compose service) | yes: Running; read all 119,017 records of each topic, no day closed (`kind_full.json`, `drift`) | yes: Pod Running; its output on EKS is not recorded in a file. Not in Session A |
| Prometheus and Grafana | [`infra/compose/prometheus.yml`](../infra/compose/prometheus.yml), [`infra/compose/grafana/`](../infra/compose/grafana/) (dashboards generated by `build_dashboard.py`) | none (upstream) | yes: `prometheus`, `grafana`, `lag-exporter` (profile `obs`) | yes: kube-prometheus-stack; both dashboards loaded and answering (`kind_full.json`, `dashboards`) | yes: Pods Running in the M14 session. In Session A Grafana was in `CrashLoopBackOff` (`eks_session_a.json`) |
| Operators and add-ons | [`infra/helm/`](../infra/helm/) | none | no | yes: cert-manager, Strimzi, Flink operator, Kafka exporter (`kind_full.json`) | yes: the same, plus the EKS add-ons (EBS CSI, Pod Identity agent, CoreDNS, kube-proxy) in the pod lists |
| Batch features and training | [`batch/spark/`](../batch/spark/), [`ml/`](../ml/) | none (not images) | Spark `local[*]` and local training | no | AWS Glue 5.1 for HI-Large (`results/M09/hi_large/glue_features_result.json`); SageMaker for training and scoring (`results/M12/`, `results/M13/`). These are not on the EKS cluster |

Two things the table should not be read as saying: "yes" on kind is a rehearsal that proves the charts and the counts, not throughput or cost (D103); and "Running" in a pod list proves the Pod started, not that its output was checked, which is why the table says where a figure exists and where it does not.

What each cluster run compared: the kind and the EKS runs replayed the same 120,000-message slice of HI-Small (from 2022-09-05, 3,000 msg/s) and compared counts with a local reference run. `results/M14/eks_session.json`: 120,000 in `tx.canonical`, 119,017 scores, 65 alerts, 64 cases, 64 `case_jobs`, status PASS, with `audit_log` compared without the draft worker's own rows (the first report failed on exactly that, `results/M14/eks_session_first_report.json`, D105). Session A, with two banks, matched 19 alerts and 18 cases (`results/M09/eks_session_a.json`).

## Kafka topics

Sources: [`config/banks.yaml`](../config/banks.yaml), [`infra/compose/topics.sh`](../infra/compose/topics.sh) (what `make topics` creates), [`infra/helm/kafka/`](../infra/helm/kafka/) and its profiles, the Avro contracts in [`contracts/`](../contracts/), `docs/runbook_dlq.md`, and the offsets in `results/M14/eks_session.json` (`offsets_check`).

| Topic | Producer | Consumer | Key | Partitions: local / EKS (min12) | Purpose |
|---|---|---|---|---|---|
| `bank_a.raw` | replayer | connector A | sender account | 6 / 2 | Bank A's records as CSV lines |
| `bank_b.raw` | replayer | connector B | sender account | 6 / 2 | Bank B's records as JSON |
| `bank_c.raw` | replayer | connector C | sender account | 3 / 2 | Bank C's records, semicolon CSV |
| `tx.canonical` | the three connectors | Flink job | `sender_key` (`<bank>:<account>`) | 12 grown to 18 / 18 | one Avro `CanonicalTx` for every bank; each connector writes only its own partition range (A 0 to 5, B 6 to 11, C 12 to 17, D57, D88) |
| `tx.dlq` | connectors | nobody automatically; a person reads it ([`runbook_dlq.md`](runbook_dlq.md)) | the original key | 1 / 1 | records that did not map: JSON with the raw text, `error_code`, source topic, partition, offset and mapping version |
| `tx.late` | Flink (side output) | nobody; its count is read by the parity and latency checks | `tx_id` | 1 / 1 | legs that arrived after the watermark, as `CanonicalTx` |
| `tx.features` | Flink job (transactional sink) | scorer; drift monitor | `tx_id` | 12 / 4 | Avro `FeatureVector`: 85 features as of just before the transaction |
| `tx.scores` | scorer | alert service; drift monitor; reconciliation | `tx_id` | 12 / 4 | Avro `Score`: score, model version, SHAP top contributions for candidates |

The partition counts are the real ones of each deployment: the compose numbers are `topics.sh` (canonical, features and scores) and the registry's `raw_partitions` (A 6, B 6, C 3); the EKS numbers are the profile's `partitions` in `infra/helm/profiles/min12/kafka.yaml` (the raw topics 2 per bank, because there is one connector Pod per bank, D83; canonical 18 because the three ranges end at partition 17, D102), and the 18 canonical, 4 features and 4 scores partitions are visible in `offsets_check` of `eks_session.json`. Retention differs too: `topics.sh` sets 48 h, 7 d, 7 d, 24 h and 48 h for canonical, DLQ, late, features and scores and the registry sets 24 h for the raw topics, while EKS has no time retention at all and a size cap per partition (see below).

One consequence worth knowing when reading offsets: an end offset counts the exactly-once sink's transaction commit markers as well as records, so `tx.features` has more offsets than records (the M14 EKS run: 119,017 committed records, end offsets 119,049; `eks_session.json`, `committed_records`). The comparison with the local run is therefore on committed records (D103).

## Postgres tables

Source: [`contracts/postgres_schema.sql`](../contracts/postgres_schema.sql) (contract version 2.3, D69). It is applied at compose start and by the Postgres chart's init step. Two roles: `aml_service` (internal services, `BYPASSRLS`) and `aml_api` (the review API, subject to row-level security, reached only through `services/common/db.py:tenant_tx`, which sets `app.bank_id`, `app.role` and `app.user_id`).

| Table | What it holds | Written by | Row-level security |
|---|---|---|---|
| `cases` | one case per bank, subject account and day | alert service (insert, as `aml_service`); draft worker and review API update `status` | yes (enabled and forced; policy `tenant_cases`) |
| `alerts` | one row per alerted transaction, unique on `tx_id`, with score, threshold version, model version, the feature values as scored and the top SHAP contributions | alert service, in the same transaction as the case and the job | yes (`tenant_alerts`) |
| `case_jobs` | the transactional outbox: one draft job per case, claimed with `FOR UPDATE SKIP LOCKED` | alert service inserts; draft worker claims and updates | no policy and no grant to `aml_api`: only services touch it |
| `case_evidence` | the evidence graph cut at the alert time | draft worker (`services/agent/evidence.py`) | yes (`tenant_evidence`, through the case's bank) |
| `case_drafts` | each draft attempt: model, prompt version, validator status and errors, tokens, `cost_usd`, `stop_reason` | draft worker (`services/agent/drafts.py`) | yes (`tenant_drafts`) |
| `decisions` | the analyst's escalate or dismiss, reason code, cited draft, edit distance | review API (`services/common/decisions.py`, as `aml_api`, column-limited INSERT) | yes (`tenant_decisions`) |
| `audit_log` | `system:alerts` `alert_attached`, `system:agent` `draft_created`, the reviewer's decisions, drift alerts | alert service, draft worker, review API, drift monitor | yes (`audit_read`, `audit_write`) |
| `study_events` | view and decision timing for the triage study | review API | yes (`tenant_study`) |
| `bank_thresholds` | the threshold each bank is served, with the model it was tuned for (`model_version`) | seeded by `services/common/thresholds.py` (`make seed-thresholds` locally, the Postgres chart's seed Job on Kubernetes from `bank_thresholds_owners3.csv`); read by the scorer and the alert service | yes (`tenant_thresholds`, SELECT only) |
| `draft_feedback`, `qa_samples`, `approvals` | the tables of loops 2 to 4 (draft feedback, QA sample, maker-checker approvals) | no service or UI inserts into them (loops 2 to 4 were cut, D72); they are exercised by `contracts/rls_isolation_test.sql` and `make test-rls` | yes |

Eleven of the twelve tables have row-level security enabled and forced; `case_jobs` is the one without. `make test-rls` writes `results/M07/hi_small/isolation.json` (D69). On kind, the review API returned Bank C's case 1 with its draft to a Bank C request and a 404 to a Bank A request (`kind_full.json`, section `drafts`, `other_bank_status`).

## How the compose and EKS deployments differ

The two deployments run the same applications and the same contracts. What differs is the platform around them. "EKS" below means the `min12` profile of the M14 session (6 nodes, 12 vCPUs; [`infra/helm/profiles/min12/`](../infra/helm/profiles/min12/)) unless another profile is named; kind uses the `kind` profile and is the free rehearsal of the same charts.

| | Docker Compose (local) | EKS (Helm releases, [`releases.yaml`](../infra/helm/releases.yaml)) |
|---|---|---|
| **Kafka** | One Redpanda broker (`redpandadata/redpanda:v26.3.1`), replication factor 1, topic auto-creation off, with its built-in schema registry and a console | Strimzi 1.3.1 operator and Kafka 4.2.2 in KRaft, one broker that is also the controller on min12 (replication factor 1, min in-sync replicas 1: a stated limitation; q16 has three brokers with replication factor 3); topics are `KafkaTopic` resources; a separate `confluentinc/cp-schema-registry` Deployment, because Strimzi has none (D83). The broker volume is a 100 Gi gp3 claim with `deleteClaim: true` |
| **Flink checkpoint interval** | Chosen per run: `make flink-deploy CKPT=`, default `5s` in the Makefile and in `ops/flink_job.py`; `make demo`, the chaos runs and the parity run used 5 s, and the latency matrix measured 1, 5 and 10 s for exactly-once and 5 s for at-least-once (`results/M05/hi_small/latency_matrix.json`). Checkpoints go to a local directory (`file:///flink-checkpoints`) | 30 s: `checkpointMs: 30000` in the `min12`, `q16` and `full24` profiles (`infra/helm/profiles/*/flink-job.yaml`), because S3 PUTs are billed (the comment there says the 5 s of the local latency runs needs a deliberate override). The chart default is 5 s and kind keeps it. Checkpoints go to `s3://<scale bucket>/checkpoints/<run>`. Because the exactly-once sink commits at checkpoint completion, score latency on EKS includes up to one interval of commit delay, and any latency figure from it has to say so (D81 update) |
| **State backend and memory** | RocksDB, 1 g managed memory, TaskManager process size 4 g, 4 slots (`docker-compose.yml`, D55) | RocksDB, 1 g managed memory, parallelism 4 as 2 TaskManagers with 2 slots each, a TaskManager asks 1.4 CPU and 5 GiB (`infra/helm/flink-job/values.yaml`, min12 profile); run by the Flink Kubernetes operator 1.16.1 as a `FlinkDeployment` |
| **Getting at the services** | Published on `127.0.0.1` only: Flink UI 8081, Redpanda console 8082, Postgres 5432, MLflow 5001, Prometheus 9090, Grafana 3000, schema registry 18081, Kafka 19092; the review API (`make api`) on 8000 and the UI (`make ui`) on 5173 | Nothing is exposed. Every Service is a ClusterIP (no `LoadBalancer`, no `NodePort`, no Ingress; a guard in the Makefile and a test look for both, D83). The way in is `make cloud-port-forward` (or `make kind-port-forward`), which runs `kubectl port-forward` per service in [`ops/port_forward.py`](../ops/port_forward.py), bound to `127.0.0.1`: UI 18080, API 18000, Grafana 13000, Flink UI 18082 (Prometheus 19090 only when asked). The ports differ from the local stack's so both can run; the Flink UI moved from 18081 to 18082 because 18081 is the compose schema registry (D105) |
| **Identity and AWS access** | None: host processes and containers read the lake from the filesystem warehouse and a JDBC catalog in Postgres | EKS Pod Identity, one IAM role per ServiceAccount, in [`infra/terraform/envs/scale/`](../infra/terraform/envs/scale/) (`iam.tf`, `eks.tf`): `flink` reads and writes only `checkpoints/` of the scale bucket; `mlflow` only `models/`; `replayer` reads the Glue bucket's `warehouse/*` and the Glue catalog; `agent` has the same read-only policy; the EBS CSI driver has its own role. The trust policy pins each role to one namespace and ServiceAccount through session tags. The scorer never touches S3: it loads the model through the MLflow server |
| **Network** | One Docker network on a laptop | No NAT gateway (it is billed per hour): two public subnets with an internet gateway, nodes with public IPs, an S3 gateway endpoint, and no load balancers (`vpc.tf`). The EKS API endpoint has no `0.0.0.0/0` default (D81) |
| **Postgres** | Container `postgres:17.12` with a named Docker volume; dev passwords from defaults in the compose file | A one-replica StatefulSet of the same image on a 10 Gi gp3 PersistentVolumeClaim (`infra/helm/postgres/`); no RDS. The claim is deleted with the StatefulSet and the StorageClass has `reclaimPolicy: Delete`, so uninstalling leaves nothing to pay for. One random password per role, kept across upgrades, in a Secret. The contract SQL is passed in with `--set-file`, so there is one copy of it (D83) |
| **The draft worker and its secret** | A host process; the key `AML_ANTHROPIC_API_KEY` is read from the environment of the process; off in `config/agent.yaml` and paid only with `SPEND=1` | No chart creates the Secret. `make cloud-llm-secret` reads `AML_ANTHROPIC_API_KEY` from the shell and sends a Secret manifest named `anthropic-api-key` to `kubectl apply --server-side` on stdin: not in argv, not in the child's environment, not in a file, not in a `last-applied` annotation (D100). The Pod reads it through `secretKeyRef` and cannot start without it, so it waits in `CreateContainerConfigError`. One replica with strategy Recreate (the chart refuses any other count), and a $0.50 per-session spend cap counted from `case_drafts.cost_usd`; the chart refuses `agent.maxUsd` above 1.00. The cap is soft: the M14 EKS session stored $0.520986 against it (D105), and the Anthropic console's limit is the hard cap. The Claude key is an application Secret, not an AWS permission: the agent's Pod Identity role only reads the lake |
| **Images** | Built locally for the laptop's architecture (the compose tags were checked for `linux/arm64`); Flink runs the stock image with the jar mounted | Ten images from [`images.yaml`](../infra/docker/images.yaml), built for `linux/amd64`, tagged with the full 40-character git SHA (never `latest`), pushed to ECR; `cloud-deploy` refuses unless ECR has the HEAD tag. kind builds native images tagged `stream-aml/<name>:dev` |
| **The lake and the model** | Filesystem Iceberg warehouse with a Postgres JDBC catalog; model in the local MLflow, the provenance gate writes the attestation, `make apps` serves it | The replayer and the draft worker read Iceberg on S3 through the Glue Data Catalog (read-only). The model reaches the cluster with `make cloud-model-publish`, which copies the registry rows and the run and model files into the cluster's MLflow (artifacts in `s3://<scale bucket>/models`) and creates the ConfigMap `scorer-attestation`; the scorer Pod mounts it and does not start without it. `eks_session.json` records the cluster's copy equal to the local attestation file byte for byte (sha256 equal) |
| **Kafka retention** | 24 h to 7 d by topic (`topics.sh`, registry) | No time retention (`retention.ms=-1`) on any topic, and a size cap `retention.bytes` per partition from `results/M14/kafka_disk_budget.json`. Replayed records carry their 2022 event time as the Kafka timestamp, so a time limit made the broker delete segments during a replay (kind run 1, D83, D84); a replay in which any partition's log start offset is above 0 is marked INVALID (`eks_session.json` says VALID) |
| **Thresholds and banks** | `make seed-thresholds`; banks from `config/banks.yaml` through `make topics` and compose services | The same `config/banks.yaml` is read by the charts (`ops/helm_banks.py`): no chart names a bank (D100). Thresholds are seeded by a Helm hook Job from `bank_thresholds_owners3.csv` (A, B and C, the budget rule) |
| **Monitoring** | `prometheus`, `grafana`, `lag-exporter` in profile `obs` | kube-prometheus-stack, PodMonitors for the apps, Flink and the Kafka exporter, and the two dashboards as ConfigMaps from the same generated JSON. On min12 Grafana is placed on the apps nodes (D103) |
| **Lifetime** | Until `make down` | Created and destroyed by `cloud-up` and `cloud-down`, each behind a plan and a typed `yes`; `make teardown-check` lists what is left. After the M14 session it first said NOT CLEAN and was fixed and re-run CLEAN (D105) |

What the table does not say: the cost of a session was not measured (D105 says the plan's figures are still estimates), and EKS throughput is a Flink-stage measurement only (`results/M14/eks_throughput.json`: Flink's `pendingRecords` stayed 0 at 1,500, 3,000 and 6,000 msg/s offered for 90 s each, while the scorer's committed lag peaked at 186,308 and was 0 again after 45 s; D105). There is no end-to-end throughput claim.

## Where to read next

- Why each design choice was made: [`design_decisions.md`](design_decisions.md); the full log: [`decisions.md`](decisions.md).
- How it was built, phase by phase: [`build_phases.md`](build_phases.md).
- Which model runs where: [`models.md`](models.md).
- Running the stacks: [`setup_local.md`](setup_local.md) and [`deploy_aws.md`](deploy_aws.md); the EKS session plan: [`eks_session_m14_plan.md`](eks_session_m14_plan.md); the first cloud session's runbook: [`runbook_session_a.md`](runbook_session_a.md).
- What is weak or unfinished: [`limitations.md`](limitations.md).
