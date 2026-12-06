# Deploy on AWS

This project runs on AWS as **four independent stacks**, each created, used and destroyed with `make` targets. None of them is needed to run the system locally ([`setup_local.md`](setup_local.md)).

| Stack | Terraform root | What it runs | Result files |
|---|---|---|---|
| **Bootstrap** (once) | `infra/terraform/bootstrap` | the Terraform state bucket and cost budgets | none |
| **Glue** (batch) | `infra/terraform/glue` | CSV → Iceberg and the 85 features on HI-Large (179,702,229 rows), checked through Athena | `results/M09/hi_large/` |
| **SageMaker** (ML) | `infra/terraform/sagemaker` | training the HI-Medium recipe (model S); scoring all of HI-Large with L, S and T | `results/M12/`, `results/M13/` |
| **EKS** (the whole system) | `infra/terraform/envs/scale` + `infra/helm/` | Kafka, Flink, scorer, alerts, Claude worker, API, UI, drift monitor, monitoring, three banks | `results/M09/eks_session_a.json` (two banks, Session A), `results/M14/` (three banks) |

**Contents:** [0. Read first](#0-read-first-safety-and-cost) · [1. One-time setup](#1-one-time-setup) · [2. Glue](#2-glue-batch-features-on-hi-large) · [3. SageMaker](#3-sagemaker-training-and-scoring) · [4. EKS](#4-eks-the-whole-system) · [5. Free rehearsal on kind](#5-free-rehearsal-on-kind) · [6. Teardown](#6-teardown-and-leftover-checks) · [7. Console screenshots](#7-console-screenshots-before-teardown)

---

## 0. Read first: safety and cost

- **Every AWS-touching target is named `cloud-*`.** The Terraform-backed ones (`cloud-bootstrap`, `cloud-glue-up`, `cloud-glue-down`, `cloud-sagemaker-up`, `cloud-sagemaker-down`, `cloud-up`, `cloud-down`) show the plan and wait for you to type `yes`; so do the other `cloud-*` targets that bill or write (Glue runs, validate and spot check; EKS images, deploy, replay, report, model publish, throughput; the Claude secret), with a banner that says what they will call and bill. The read-only ones (`cloud-preflight`, `cloud-port-forward`) do not ask. None uses `-auto-approve`, and the ones that ask refuse to run without a terminal. The SageMaker job targets (`cloud-sagemaker-train`, `-score-large`, `-score-t`, `-eval`) print the job's cost ceiling and start without a prompt, so run each only when you mean to. Never run raw `terraform apply/destroy`, `helm install/uninstall` or `kubectl delete` against these stacks.
- **Account limits.** Built on an AWS Free-plan account with no card ([D16](decisions.md)): EC2 and EKS nodes are limited to `t3`/`t4g` micro and small, `c7i-flex.large` and `m7i-flex.large`; EMR and MSK are unavailable, so Spark runs on **AWS Glue 5.1** ([D23](decisions.md)). A paid account works too.
- **Guardrails in the Terraform:** S3 backend with a lock file; `default_tags` on every resource (`project=stream-aml`); **no NAT gateway** and **no `LoadBalancer` service** (port-forwarding only); Glue jobs with a timeout and 0 retries; Strimzi volumes deleted with the cluster.
- **Region** `us-east-2`; AWS CLI profile **`stream-aml`** for everything ([D35](decisions.md)).
- **Cost.** The EKS profile `min12` is an ESTIMATE of **$0.7067 per hour** at list prices read 2026-12-03 (6 nodes $0.5526, EKS control plane $0.1000, EBS $0.0241, public IPv4 $0.0300; $0.7078 with Postgres' 10 GB volume). It leaves out cross-AZ transfer, S3, ECR, CloudWatch and the Claude API. Source: [`node_budget_min12.json`](../results/M14/node_budget_min12.json). What the M14 session actually cost was not measured ([D105](decisions.md)). Glue and SageMaker bill per job; each job target prints its ceiling before it starts. The meter on EKS runs from the end of `cloud-up` to the end of `cloud-down`.
- **Tear down the same day.** Section 6.

## 1. One-time setup

### 1.1 Tools

| Tool | Used for |
|---|---|
| AWS CLI v2 | the `stream-aml` profile and `aws login` |
| Terraform | every stack (`make tf-check` validates them offline) |
| `kubectl`, Helm | the EKS stack |
| Docker with `buildx` | cross-building the 10 images for `linux/amd64` |
| `uv sync` | includes `awscrt`, which an `aws login` profile needs (`uv run python -m ops.aws_crt` exits 0) |

### 1.2 Profile and sign-in

```bash
aws configure --profile stream-aml           # region us-east-2
aws login --profile stream-aml               # refresh before each session; it can expire mid-session
aws sts get-caller-identity --profile stream-aml
```

### 1.3 Bootstrap: state bucket and budgets

```bash
cp infra/terraform/bootstrap/terraform.tfvars.example infra/terraform/bootstrap/terraform.tfvars
#   fill in expected_account_id and alert_email (the file is gitignored)
make cloud-bootstrap                         # shows the plan, type yes
```

- The provider refuses any account other than `expected_account_id`.
- This root's own state is local (it creates the bucket the others use): back up `infra/terraform/bootstrap/terraform.tfstate` outside the repo.
- Three monthly budgets ($5, $20, $50) count only costs tagged `project=stream-aml`; a fourth, whole-account budget ($50, no tag filter) is the backstop ([D77](decisions.md)). Activate `project` as a **cost-allocation tag** in Billing after the first apply (it can take up to 24 h to appear). Details: [`infra/terraform/bootstrap/README.md`](../infra/terraform/bootstrap/README.md).

## 2. Glue: batch features on HI-Large

```bash
cp infra/terraform/glue/terraform.tfvars.example infra/terraform/glue/terraform.tfvars   # account id
make cloud-glue-up                                   # zips batch/ features/ connectors/banks/ from HEAD (commit first); bucket, role, databases, jobs, Athena

# upload the raw transactions file to the landing prefix (terraform output landing_uri); landing/ expires after 7 days
aws s3 cp "$AML_DATA_ROOT/raw/HI-Large_Trans.csv" s3://stream-aml-glue-<account>/landing/hi_large/ --profile stream-aml

make cloud-glue-run JOB=csv_to_iceberg DS=hi_large   # CSV -> Iceberg aml_hi_large.raw_transactions
make cloud-glue-run JOB=features DS=hi_large         # the 85 features -> aml_hi_large.features_tx
make cloud-glue-validate DS=hi_large                 # Athena row and laundering counts (compared with the local ingest record if one exists)
make cloud-glue-spotcheck DS=hi_large                # 1,000 transactions x 85 features vs the local reference
```

For HI-Large there is no local ingest record to compare with (`results/M01/hi_large` does not exist), so `matches_local_reference` in `glue_validate.json` is null; the source counts in [`source_counts.json`](../results/M09/hi_large/source_counts.json) are the reference (179,702,229 rows, 225,546 laundering). Only the transactions file is uploaded: the `csv_to_iceberg` job reads `s3://<bucket>/landing/<ds>/HI-Large_Trans.csv` and nothing else (`run_arguments` in [`ops/cloud_glue.py`](../ops/cloud_glue.py)). On Glue the job writes `raw_transactions` only; the `patterns` table is a local step (`make iceberg`). `HI-Large_Trans.csv` is 17,052,760,651 bytes ([`source_counts.json`](../results/M09/hi_large/source_counts.json)).

The Spark code is the same `batch/spark/` code that runs locally; it runs on Glue 5.1 unchanged. What was measured: 179,702,229 rows × 85 features, a run of 2,796 s with the Iceberg write stage taking 2,445 s, and a spot check of 1,000 transactions (85,000 cells) with 0 mismatches ([`glue_features.json`](../results/M09/hi_large/glue_features.json), [`glue_features_result.json`](../results/M09/hi_large/glue_features_result.json), [`spot_check.json`](../results/M09/hi_large/spot_check.json)). The first three feature runs failed: the first with a shuffle error that more partitions did not fix, the second on the hottest accounts, and the third because the sliced code had not been deployed. The fourth, with accounts of more than 500,000 legs cut into 2-day slices, succeeded; `cloud-glue-run` now refuses to start unless what is in S3 is what HEAD builds ([D78 to D80](decisions.md)). Start with `DS=hi_small` if you want a cheap first run.

**Teardown:** `make cloud-glue-down` deletes the stack **including the warehouse** in the bucket. Take the console screenshots in [section 7](#7-console-screenshots-before-teardown) first. The SageMaker scoring step below reads features from this warehouse, so tear Glue down last.

## 3. SageMaker: training and scoring

The order below is the order that works on a fresh checkout. What reads and writes what:

- `cloud-sagemaker-score-large` scores HI-Large with **L and S together**; `cloud-sagemaker-score-t` scores it with **T alone**. Both read `features_tx` from the Glue warehouse.
- `cloud-sagemaker-eval` downloads the L and S scores, then reads the HI-Large labels **once** (an Athena UNLOAD into `var/m12/labels`) and evaluates L and S ([D90](decisions.md), [D94](decisions.md)). It is the only make target that writes `var/m12/labels`.
- `make m13-t-eval` evaluates T with those labels (no new Athena read) and reads L and S back from the committed `results/M12/hi_large/cross_eval.json`. It therefore needs `var/m12/labels` first, which means `cloud-sagemaker-eval` has to have run, and that in turn needs L's and S's scores ([D96](decisions.md), [D97](decisions.md)).

```bash
make cloud-sagemaker-up                    # bucket with a 7-day lifecycle, execution role, log groups

# A. train the HI-Medium recipe on SageMaker (model S)
make sagemaker-export                      # local: HI-Medium train + validation -> Parquet (the test split is never exported)
make cloud-sagemaker-upload                # Parquet + job scripts -> the bucket
make cloud-sagemaker-train                 # ml.g6.4xlarge by default (12 threads); downloads the model
make sagemaker-match                       # local: S vs the local champion on the 6,380,410 validation rows (it FAILED, D92)

# B. score all of HI-Large with L and S, read the labels once, evaluate
make sagemaker-export-champion             # local, needs make up: L's model file for the scoring job
make cloud-sagemaker-score-large TRIAL=1   # one file per instance first
make cloud-sagemaker-score-large           # all 179,702,229 rows, 2 x ml.t3.xlarge
make cloud-sagemaker-eval                  # downloads the scores, labels (one Athena UNLOAD), results/M12/hi_large/cross_eval.json

# C. the tuned model T (HI-Medium steps are local and need the SSD)
make m13-search                            # 40 Optuna trials on HI-Medium validation PR-AUC
make m13-confirm                           # the best trial x seeds 0-4; writes the model files under var/m13/models
make m13-t-thresholds                      # T's thresholds on validation rows only
make m13-t-final                           # T's ONE HI-Medium test read, logged
make m13-t-export                          # T's model file for the job (var/m13/model_T)
make cloud-sagemaker-score-t TRIAL=1       # one file per instance first
make cloud-sagemaker-score-t               # all 179,702,229 rows, 2 x ml.t3.xlarge
make cloud-sagemaker-fetch-t               # download T's scores; row count checked against the lake
make m13-t-eval                            # local: T on HI-Large (tail-free and all-test) next to L, S and the rules

make cloud-sagemaker-down                  # deletes the bucket's contents too (refuses while a job is running)
```

Step B can be skipped only if `var/m12/labels` already exists on your machine; there is no make target that reads the labels alone. The raw command behind that step is `AWS_PROFILE=stream-aml uv run python -m ops.sagemaker_job labels` (one Athena UNLOAD, workgroup `stream-aml`; it is the label read of D90, so run it deliberately). The HI-Medium champion L must be in your local MLflow for `sagemaker-export-champion`, and the HI-Medium Iceberg and feature tables must exist locally for steps A and C (`make iceberg` and `make features` with `DS=hi_medium`, then `make train DS=hi_medium`).

Recorded job spend (from the jobs' billable seconds, not from the bill): S training $0.2412, the L-and-S scoring job $0.1896, T's scoring job $0.2392 ([`sagemaker_train.json`](../results/M12/hi_large/sagemaker_train.json), [`M12 sagemaker_score.json`](../results/M12/hi_large/sagemaker_score.json), [`M13 sagemaker_score.json`](../results/M13/hi_large/sagemaker_score.json)).

**What to know:** S is not an exact reproduction of the local model L. The match check failed: on HI-Medium validation 6,380,337 of 6,380,410 rows had a different score and PR-AUC was 0.607337 (L) against 0.624987 (S) ([D92](decisions.md)). The same training script run locally reproduces L bit for bit, so only the platform differs (macOS arm64 against the Linux XGBoost build); a synthetic probe suggests seeded column sampling is not reproducible across the two builds, which is an inference, not a tested cause ([D93](decisions.md)). Both models are kept and evaluated side by side ([D94](decisions.md)). The headline model T was tuned and trained locally ([D95](decisions.md), [D96](decisions.md)) and scored on SageMaker.

## 4. EKS: the whole system

Runbook with every check and how to read a FAIL: [`runbook_session_a.md`](runbook_session_a.md). The M14 three-bank variant: [`eks_session_m14_plan.md`](eks_session_m14_plan.md).

### 4.1 Before you start

| Check | How |
|---|---|
| Clean tree at the commit you want to run (image tags are HEAD's full SHA; `cloud-images-build` and `cloud-images` both refuse a dirty tree) | `git status --short` prints nothing |
| Fresh sign-in | `aws login --profile stream-aml` right before `cloud-up` |
| 30 GB free on this machine (images and build cache; the 10 amd64 images are 3,389,050,601 bytes as Docker reports them, [`image_sizes_amd64.json`](../results/M14/image_sizes_amd64.json)) | `df -h .` |
| Docker with `buildx` | `docker buildx version` |
| The scale tfvars | `cp infra/terraform/envs/scale/terraform.tfvars.example infra/terraform/envs/scale/terraform.tfvars`; set the account id, `admin_principal_arn` (your role **with its path**) and `endpoint_public_access_cidrs` (your IP /32) |
| The local stack up (model publishing copies the champion from the local MLflow and Postgres containers) | `make up` |
| The model's attestation exists | `ls results/M05/hi_small/attestation.json` |
| The Glue table is readable from here (the replayer reads the lake) | `make cloud-replayer-readcheck` |
| The node profile fits your vCPU quota (`cloud-up` runs this first) | `make cloud-preflight PROFILE=min12` |

### 4.2 What `cloud-up` creates (profile `min12`)

A VPC with two public subnets in two AZs, an internet gateway and an S3 gateway endpoint (no NAT, no load balancer); an EKS cluster `stream-aml-scale` (Kubernetes 1.36, the default of `kubernetes_version`; the M14 cluster reported v1.36.5); **6 nodes, 12 vCPUs**: system 1 × m7i-flex.large, Kafka 1 × m7i-flex.large, Flink 2 × m7i-flex.large, apps 2 × c7i-flex.large; Pod Identity roles for Flink, the replayer, MLflow and the draft worker; 10 ECR repositories; an S3 bucket for checkpoints. Helm then installs, in the order of [`infra/helm/releases.yaml`](../infra/helm/releases.yaml): storage, cert-manager, Strimzi, the Flink operator, monitoring, dashboards, Postgres, Kafka, Schema Registry, MLflow, the Flink job, the review API and UI, and the apps; the replayer is installed at replay time.

### 4.3 The session

```bash
make cloud-images-build                    # LOCAL, free: the 10 images for linux/amd64, tagged with HEAD's SHA
make cloud-up PROFILE=min12                # BILLS FROM HERE. yes, then terraform's plan and yes
make cloud-images                          # push the images to ECR
make cloud-llm-secret                      # optional: puts AML_ANTHROPIC_API_KEY from your shell in the cluster
                                           # (sent on stdin, never written); the draft worker spends from now, soft cap $0.50
make cloud-deploy                          # every Helm release; the scorer waits for the next step
make cloud-model-publish                   # champion v3 + its attestation into the cluster's MLflow
make cloud-replay SETS="dataset=hi_small combined=true maxMessages=120000 from=2022-09-05 pacing.mode=rate pacing.value=3000"
make cloud-report                          # waits until drained, compares every count with the local run: PASS or FAIL
```

Look at it while it runs:

```bash
make cloud-port-forward                    # review UI 127.0.0.1:18080, API :18000, Grafana :13000, Flink UI :18082
kubectl --kubeconfig var/kube/scale.config get nodes -L group
kubectl --kubeconfig var/kube/scale.config get pods -A
kubectl --kubeconfig var/kube/scale.config logs <pod> -n aml --tail 100
```

Optional throughput step (the Flink stage's `pendingRecords`, one fresh day per rate):

```bash
make cloud-port-forward ONLY=prometheus    # in another terminal
make cloud-throughput RATES=1500,3000,6000 DURATION=90     # the defaults are 3000,6000,10000 for 90 s
```

Finish:

```bash
git diff --stat results/                   # M14: cloud-model-publish replaced the M09 publish record (D105); check before committing
git add results/ && git commit -m "results: EKS session"
make cloud-down PROFILE=min12              # Helm uninstall, waits for volumes, then terraform destroy
make teardown-check                        # repeat until it prints CLEAN
```

**The two-hour rule.** If the cluster is not healthy two hours after `cloud-up` has finished (every node Ready, every pod Running or Completed, the replay under way or done), stop debugging on the meter: `make cloud-down`, then reproduce the fault on kind (section 5). A failed step is retried at most once. If the sign-in expires mid-session, sign in again and go straight to `cloud-down`.

**What was measured** (M14, three banks, profile `min12`): the second `cloud-report` PASSED with every count equal to the local run (120,000 canonical records, 119,017 scores, 65 alerts, 64 cases, 64 case jobs). The first report FAILED on one count, `audit_log` (expected 65, got 80), because the draft worker writes its own audit rows (15 rows with actor `system:agent`); the check was redefined to compare the rows of every other actor and to report the worker's separately, and both reports are kept ([`eks_session_first_report.json`](../results/M14/eks_session_first_report.json), [`eks_session.json`](../results/M14/eks_session.json)). The draft worker produced 15 drafts accepted by the validator; 2 first attempts were rejected by it and passed on retry, and its stored spend was $0.520986 against the $0.50 soft cap ([D105](decisions.md)).

*Throughput, as measured:* Flink's `pendingRecords` stayed at 0.0 at 1,500 / 3,000 / 6,000 msg/s offered over 90 s windows (the replayer delivered 1,483.5, 2,970.3 and 5,921.1 msg/s); the scorer's committed lag peaked at 186,308 and the other groups were back to 0 within the 45 s settle. This is not an end-to-end claim ([`eks_throughput.json`](../results/M14/eks_throughput.json), [D105](decisions.md)).

<!-- VIDEO PLACEHOLDER: EKS session clip (docs/demos.md, video 2). -->

## 5. Free rehearsal on kind

The same Helm charts on a local `kind` cluster, no AWS call, no cost:

```bash
make up
make kind-rehearsal STEP=all               # or STEP=up|images|deploy|publish|replay|report|down
make kind-port-forward                     # the same four UIs
make kind-llm-secret                       # optional, the same Secret locally
```

It stops the local Flink and Redpanda while it runs. Use it to debug a chart before paying for EKS.

## 6. Teardown and leftover checks

| Stack | Destroy | Then check |
|---|---|---|
| EKS | `make cloud-down PROFILE=<the applied one>` | `make teardown-check` → `CLEAN` |
| SageMaker | `make cloud-sagemaker-down` | `make teardown-check STACK=all` |
| Glue | `make cloud-glue-down` (deletes the warehouse) | `make teardown-check STACK=glue` |
| Bootstrap | protected on purpose (`prevent_destroy`): empty the bucket including all versions and delete markers, remove the `lifecycle` block, then destroy | |

`teardown-check` is read-only. It lists anything tagged for a stack that still exists and what blocks deleting the VPC. Since [D105](decisions.md) it asks EC2 directly about each instance and network interface the tag listing still shows, because that listing keeps terminated ones for a while. It does **not** do the same for EBS volumes the tag listing reports (it does ask EC2 for the volumes the CSI driver created, and `cloud-down` waits for them to be gone before it destroys anything): look in the EC2 console under Volumes after an EKS teardown.

Versioned buckets look smaller than they are. On 2026-12-06 the Glue bucket's size listing fell from 233 GiB to 55.67 GiB although nothing had been deleted: the lifecycle rule `expire-shuffle-after-2-days` had put delete markers on 11,320 `shuffle/` objects, which hid 177.66 GiB of noncurrent versions (55.67 + 177.66 = 233.33 GiB) from a current-versions listing, which is what `teardown-check` sums, until the noncurrent-version rule removes them ([`glue_bucket_check.json`](../results/M14/glue_bucket_check.json)). The same file notes that `landing/` (the raw CSVs) is deleted by its 7-day rule: copy anything you need first.

## 7. Console screenshots before teardown

`make cloud-glue-down` deletes the warehouse and the Glue jobs with their run history, so capture these first (they go in [`demos.md`](demos.md)):

1. **Athena** (workgroup `stream-aml`, database `aml_hi_large`): the row counts of `aml_hi_large.raw_transactions` and `aml_hi_large.features_tx`, both 179,702,229 ([`glue_bucket_check.json`](../results/M14/glue_bucket_check.json)).
2. **Glue:** the job run history of the `aml-features` job with its duration (the successful run took 2,796 s).
3. **SageMaker:** the training job `aml-xgb-hi-medium-20261205-091549` and the scoring jobs `aml-score-hi-large-20261205-100944` (L and S) and `aml-score-hi-large-T-20261205-170647` (T), with status Completed.
4. **S3:** the Glue bucket's prefixes (`warehouse/`, `landing/`, `athena-results/`, `scripts/`, `shuffle/`) and the size of `warehouse/` (27.84 GiB on 2026-12-06, current versions, from the same file).

<!-- SCREENSHOT PLACEHOLDERS: docs/media/athena_counts.png, glue_job_history.png, sagemaker_jobs.png, s3_warehouse.png -->
