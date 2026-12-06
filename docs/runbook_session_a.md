# Runbook: Session A on EKS (M09 Part B)

Session A puts the whole pipeline on the `min12` node profile (6 nodes, 12 vCPUs, Kafka without
replication) and replays the **same 120,000-message slice** the local run and the kind rehearsal
used (hi_small, 2022-09-05, both banks, 3,000 messages/s). It passes when the counts equal the
local run's (`results/M05/hi_small/idempotency.json`: 119,017 scores, 19 alerts, 18 cases), the
pipeline has drained, and Kafka deleted nothing. Design notes: D84 in `docs/decisions.md`.

You type every `make cloud-*` command below in your own terminal and answer `yes` where it asks.
Nothing here is run for you.

**Durations.** Only the upper bounds are known: they are the time limits in the code, written as
"gives up after". No EKS wall time has been measured yet, so the rows say `TBD (not measured)`;
`make cloud-report` records the session's seconds in `results/M09/eks_session_a.json`, and the
next revision of this file should take its numbers from there.

## 0. Before you start

| Check | How | Why |
|---|---|---|
| Tree clean, HEAD is the commit you want to run | `git status --short` prints nothing; `git rev-parse HEAD` | image tags are HEAD's full SHA; `cloud-images-build` and `cloud-images` both refuse a dirty tree, and an image built at another commit is refused at push |
| Sign-in fresh | `aws login --profile stream-aml`, then `aws sts get-caller-identity --profile stream-aml` | every `cloud-*` target uses the profile `stream-aml`; the sign-in can expire during a session (its lifetime is `TBD (not measured)`), so log in right before `cloud-up` |
| At least 30 GB free on this machine | `df -h .` | the six linux/amd64 images of Session A are 2.59 GB as Docker reports them (`results/M09/image_sizes_amd64.json`; the four M14 images are not measured); Docker's build cache and the kind images need the rest. If you are short: `docker system prune` (you choose what to delete) |
| Docker running with buildx | `docker buildx version` | `cloud-images-build` cross-builds linux/amd64 on this arm64 machine |
| `uv sync` done | `uv run python -m ops.aws_crt` exits 0 | an `aws login` profile needs `awscrt` in the Python environment (D84); `cloud-preflight` checks it too |
| The local stack is up, for `cloud-model-publish` | `make up` | `ops.model_publish` copies model v3 out of the **local** registry: it reads the `postgres` container (localhost:5432, database `mlflow`, password `AML_PG_PASSWORD` or the compose default) and the `mlflow` container (http://localhost:5001). No other compose service is used (not Redpanda, not Flink). `docker compose ps` must show both healthy |
| The attestation exists | `ls results/M05/hi_small/attestation.json` | the scorer refuses a model without it (D68); the publish step puts it in the cluster, and the report checks it byte for byte |
| `infra/terraform/envs/scale/terraform.tfvars` exists | `ls infra/terraform/envs/scale/terraform.tfvars` | `admin_principal_arn` is the role with its path (D84) |
| The Glue table is readable | `results/M09/hi_small/replayer_readcheck.json` exists and is committed | `make cloud-replayer-readcheck` passed on this machine |

Cost while it runs: **about $0.71 per hour** on `min12` (the list-price estimate of
`python -m ops.cloud_scale cost-table`, prices read 2026-12-03: nodes $0.5526, EKS control plane
$0.1000, EBS $0.0241, public IPv4 $0.0300). It is an estimate, not a measurement, and leaves out
cross-AZ transfer, S3, ECR and disk growth. The manual plans 2.5 hours for Session A: about $1.77.
The meter runs from the moment `cloud-up` finishes until `cloud-down` finishes.

## The 2-hour rule

Two hours after `cloud-up` has finished (about $1.41 at the estimate above), the cluster must be
healthy: every node `Ready`, every Pod in `aml`, `kafka`, `cert-manager` and `monitoring` `Running` or `Completed`, and
the replay under way or done. If it is not, **stop debugging on the cluster**: run
`make cloud-down PROFILE=min12`, then `make teardown-check`, and reproduce the fault locally with
`make kind-rehearsal STEP=all` (free, the same charts). Look at the cluster only with:

```
kubectl --kubeconfig var/kube/scale.config get nodes
kubectl --kubeconfig var/kube/scale.config get pods -A
kubectl --kubeconfig var/kube/scale.config describe pod <pod> -n <ns>
kubectl --kubeconfig var/kube/scale.config logs <pod> -n <ns> --tail 100
```

(`var/kube/scale.config` exists after `cloud-deploy` has run.) A failed step is not retried more
than once; the second failure is the signal to run `cloud-down`.

## 1. The steps

Run them in this order. It is the order of the kind rehearsal: **deploy, then model-publish, then
replay**. The `apps` release is installed without `helm --wait` because its scorer Pod cannot start
until `cloud-model-publish` has created the attestation ConfigMap. `helm` therefore returns, and
the scorer sits in `ContainerCreating`; that is expected, not a fault.

### 1.1 `make cloud-images-build` (local, free, no AWS call; before the cluster exists)

```
make cloud-images-build
```
Expected: one `<name>: building ...` line per image (replayer, connector, flink-features, scorer,
alerts, mlflow), or `<name>: <sha12> is already built here (linux/amd64): kept`, then
`built for linux/amd64 at <sha12>: ...`. The images are tagged `stream-aml-amd64/<name>:<HEAD>`
(not `stream-aml/<name>`: the kind rehearsal builds arm64 under that name).
Duration: `TBD (not measured)`; a repeat at the same commit is a no-op.
If it prints `NOT BUILDING: tracked files have uncommitted changes`, commit first.

### 1.2 `make cloud-preflight`

Expected: `profile min12: 6 nodes = 12 vCPUs; quota 16, running R, free F: fits`
(`R` is whatever the other project is running). `DOES NOT FIT` names a smaller profile: stop and
tell the owner of the quota; do not run `cloud-up`.
Duration: seconds.

### 1.3 `make cloud-up` (bills from here)

```
make cloud-up
```
Expected: the guard lines (`guard-up`, `guard-admin`), a banner naming `min12`, 6 nodes, 12 vCPUs,
the hourly figure; type `yes`. Terraform prints its plan, then asks `yes` again. It ends with
`Apply complete! Resources: <n> added, 0 changed, 0 destroyed.` (`<n>` for `min12`:
`TBD (not measured)`; the probe on `none` created 47.)
Duration: `TBD (not measured)`. Terraform's own timeouts apply. If the apply seems stuck, look at the node groups in the AWS
console before you do anything else, and remember that the 2-hour rule counts from the apply's end.

### 1.4 `make cloud-images`

```
make cloud-images
```
Expected: banner, `yes`, then `<name>: pushing <sha>` per image, or
`<name>: <sha12> is already in ECR (tags are immutable): skipped`; `nothing to push` if all are
there. It builds nothing. `NOT PUSHING: HEAD is <sha12> and these are not ready here` lists images
that are missing, built from another commit or not amd64: run `make cloud-images-build`, then this
again.
Duration: `TBD (not measured)`; it is bound by upload speed (2.59 GB before compression).

### 1.5 `make cloud-deploy`

```
make cloud-deploy
```
Expected: banner, `yes`; `all 10 images are tagged <sha12> in ECR` (6 at Session A; M14 added the draft worker, the review API, the review UI and the drift monitor, which are not built or measured yet); then `helm: <release>` in this
order, each returning before the next starts: `storage`, `cert-manager`, `strimzi`,
`flink-operator`, `monitoring`, `postgres`, `kafka`, `schema-registry`, `mlflow`, `flink-job`,
`apps`. The limits (from `infra/helm/releases.yaml`): a release with `--wait` gives up after 15 min
(`postgres` 10, `monitoring` 20); the Kafka custom resource must be `Ready` within 20 min and its
topics within 5; the FlinkDeployment must reach `RUNNING` within 15. It ends without an error.
Right after it: the scorer Pod is `ContainerCreating` (waiting for its ConfigMap); everything else
settles.
Duration: `TBD (not measured)`.

### 1.6 `make cloud-model-publish`

```
make cloud-model-publish
```
Needs the local `postgres` and `mlflow` containers (section 0). Expected: banner, `yes`, then
`published aml-xgb v3 (run <run id>) -> <repo>/results/M09/model_publish_eks.json`. Afterwards the scorer
Pod starts by itself (kubelet retries the missing ConfigMap; allow a minute or two).
`NOT PUBLISHED: <reason>` means nothing was written; the reasons are in the module's docstring.
Duration: `TBD (not measured)` (a few MB of S3 uploads).

### 1.7 `make cloud-replay`

```
make cloud-replay SETS="dataset=hi_small combined=true maxMessages=120000 from=2022-09-05 pacing.mode=rate pacing.value=3000"
```
(These are exactly the kind rehearsal's slice, `ops/pipeline_report.py:session_a_sets`.) Expected:
banner, `yes`; the command first waits for every Deployment in `aml` to be Available (gives up after
10 min with `NOT STARTING THE REPLAY ... Is the model published?`: then run section 1.6 and repeat);
then `helm: replayer`; it waits for the Job (gives up after 15,000 s), then prints
`wrote results/M09/eks_replay_<run id>.json` and `VALID: every topic's log start offset is 0`.
`INVALID RUN: ...` (exit 1) means Kafka deleted records or the Job did not complete: its counts are
not usable; go to `cloud-down`.
The slice is 120,000 messages at 3,000 per second: about 40 s of pacing, plus Pod start-up and the
pipeline behind it. Wall time: `TBD (not measured)`.

### 1.8 `make cloud-report`

```
make cloud-report
```
Expected: banner (read-only), `yes`; it prints how it defines "drained":
`drained = every replayer Job has completed, the Flink job is RUNNING, and for 120 consecutive
seconds (sampled every 15 s) nothing moved in: the end offsets of tx.canonical, tx.features,
tx.scores, the row counts of alerts, cases, case_jobs and audit_log, and the state of the Flink job.
Gives up after 3600 s: then the run is NOT drained.` Then one `sample {...}` line every 15 s, and at
the end the record and `PASS`, or `FAIL` with each reason on its own line. It writes
`results/M09/eks_session_a.json`: committed records and control records per topic, alerts, cases,
case_jobs and audit_log from the in-cluster Postgres, the comparison with the local run, the
VALID/INVALID offsets check, the attestation and thresholds checks, and the consumer lag
(information only). Minimum wall time: the 120 s of quiet plus whatever is still draining.
`make cloud-report RUN=<run id>` pins the replay record; `TIMEOUT=<s>` changes the 3600 s.
A FAIL record is still the result: keep it, commit it, and go on to `cloud-down`.

### 1.9 Commit the records, then `make cloud-down PROFILE=min12`

```
git add results/M09/eks_replay_*.json results/M09/eks_session_a.json results/M09/model_publish_eks.json
git commit -m "results(m09): Session A on EKS min12"
make cloud-down PROFILE=min12
```
`cloud-down` needs the profile the cluster was **applied** with; it refuses another one and names
the right one. Expected: banner, `yes`; helm uninstall in reverse order; it waits (gives up after
15 min) until every PVC and EBS volume of ours is gone, and stops without destroying if one is
not; then Terraform shows the destroy plan, you type `yes`, and it ends with
`Destroy complete! Resources: <n> destroyed.`
Duration: `TBD (not measured)`.

### 1.10 `make teardown-check`

```
make teardown-check
```
Expected: `CLEAN` for the scale stack, with the glue and bootstrap stacks listed as kept, each with
its approximate monthly cost. Anything else is a leftover that bills: it prints what and where.
The meter has not stopped until this says `CLEAN`.

## 2. If the sign-in expires mid-session

Symptoms: `ExpiredToken`, `Unable to load a existing login session`, `Token has expired and
refresh failed`, or any `aws` / `terraform` call that stops on credentials, from any step.

1. `aws login --profile stream-aml` (in the browser).
2. **Do not retry the step that failed.** Run `make cloud-down PROFILE=min12` straight away. The
   cluster keeps billing while you wait.
3. Then `make teardown-check` until it says `CLEAN`.

If `cloud-down` itself stopped on the sign-in half way, log in again and run it again: it is safe to
repeat (a release that is already gone prints an error and the rest carry on). If it says `the Terraform state cannot be read`,
that is a credentials problem too: log in, run it again. Never run `terraform destroy`,
`helm uninstall` or `kubectl delete` by hand.

## 3. Reading a FAIL

| Reason in `failures` | Meaning |
|---|---|
| `the pipeline did not drain within the timeout` | something kept moving, the Flink job was not RUNNING, or a replayer Job never completed; see `drained.state` for the last sample |
| `INVALID offsets check: Kafka deleted records in [...]` | a log start offset is above 0: a size cap deleted records (D84); the counts of that topic are short |
| `INVALID offsets check: a replayer Job has not completed` | the replay itself did not finish |
| `counts differ from the local run: alerts: expected 19, got N` | the pipeline produced a different result for the same slice; compare `committed_records` and `postgres_counts` with the kind rehearsal's record |
| `the attestation in the cluster is not the local file (or is missing)` | the model was not published, or another attestation was |
| `tx.scores holds N committed records, tx.features M` | the scorer had not caught up or dropped records |
| `bank_thresholds is empty in the cluster` | the Postgres chart did not load the thresholds |
| `the report stopped: ...` | a kubectl call failed (the text has its error); nothing was counted |

A control record is a Kafka transaction marker: `tx.features` has some (the Flink sink is
transactional), so its end offset is higher than its record count. The report compares **committed
records**, not end offsets.
