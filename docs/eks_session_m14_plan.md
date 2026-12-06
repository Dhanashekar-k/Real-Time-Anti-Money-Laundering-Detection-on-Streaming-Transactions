# EKS session plan (M14): the whole system on min12, three banks

Status: **a plan, nothing in it has been run on AWS.** It needs the owner's yes. Numbers marked
ESTIMATE come from list prices or from request sums; nothing here is a measurement of EKS.

## What `make cloud-up` creates (profile `min12`)

`infra/terraform/envs/scale` (see its README): a VPC with 2 public subnets in 2 AZs, an internet
gateway and an S3 gateway endpoint (no NAT, no load balancer); an EKS cluster `stream-aml-scale`
(Kubernetes 1.36, control-plane logging off); five add-ons; **6 nodes, 12 vCPUs**: system 1 x
m7i-flex.large, kafka 1 x m7i-flex.large (tainted), flink 2 x m7i-flex.large (tainted), apps
2 x c7i-flex.large; IAM roles and **Pod Identity** associations for `flink`, `replayer`, `mlflow`
and (M14) `agent`; **10 ECR repositories** (6 before M14); the scale S3 bucket. Helm then installs,
in `infra/helm/releases.yaml` order: storage, cert-manager, strimzi, flink-operator, monitoring,
dashboards, postgres, kafka, schema-registry, mlflow, flink-job, review, apps (replayer at replay).

## Cost (ESTIMATE, list prices read 2026-12-03, `results/M14/node_budget_min12.json`)

| | $/hour |
|---|---|
| 6 nodes | 0.5526 |
| EKS control plane | 0.1000 |
| EBS (6 x 20 GiB root + 100 GiB Kafka) | 0.0241 |
| public IPv4 (6) | 0.0300 |
| **total** | **0.7067** (0.7078 with Postgres' 10 GB PVC) |

Expected total: **3 hours is about $2.12**; Session A's plan was 2.5 hours, $1.77. The meter runs
from the end of `cloud-up` to the end of `cloud-down`. **Not in the figure:** cross-AZ transfer
(the cost-guard review flags it as the likeliest overrun: the cluster spans 2 AZs with a single
Kafka broker; its size was not measured), S3, ECR (10 images, 3.39 GB unpacked for linux/amd64,
`results/M14/image_sizes_amd64.json`), CloudWatch, and the Claude API (soft cap $0.50 in the chart,
at most $1.00 by the chart's ceiling; the console limit is the hard cap).

**Cross-AZ transfer, ESTIMATE (no Terraform change; an upper bound, not a measurement).** One message costs about 3,666 bytes of client-to-broker traffic: 1,337 B written (raw 183 + canonical 162 + features 866 + scores 126) and 2,329 B read (connectors, Flink, scorer, alerts, and the drift monitor on features and scores), from the uncompressed per-record sizes in `results/M14/kafka_disk_budget.json` (compression would lower it; replication is 1 on min12). If every one of those bytes crossed an AZ (the broker sits in one AZ, clients in two): **the 120,000-message replay is about 0.44 GB, $0.004 to $0.009**; **the throughput step at 3,000, 6,000 and 10,000 msg/s for 90 s each (1.71 M messages, only if no rate stops it earlier) is about 6.3 GB, $0.06 to $0.13**, at the recorded $0.010 per GB (`results/M14/node_budget_min12.json`; the upper figure counts both directions). Checkpoints to S3 go through the S3 gateway endpoint and are not in it. So the likeliest overrun the cost-guard named is small at this volume; the measured figure would need the VPC flow logs or the bill, neither of which is read here.

## Why monitoring fits min12 now, when it "failed to schedule there in Session A"

Session A's own record (`results/M09/eks_session_a.json`) does not say it failed to schedule:
Prometheus, the operator, kube-state-metrics and the node-exporters were Running on the system
node, and **Grafana was in CrashLoopBackOff (0/3, 30 restarts), cause not recorded**. On kind
Grafana was **OOMKilled** at its 160 Mi limit (the 200 Mi of the common values would have been
killed too: peak 290 to 314 MiB, sidecars 75 to 79 MiB plus a start-up spike). Now:
- Grafana is sized from that peak (384 Mi; sidecars request 104 Mi, limit 256 Mi) in every profile;
- **Grafana runs on the apps nodes on min12**, not the system node: with the Flink operator's
  webhook container counted (it has no request in its chart; 207 to 443 MiB measured) the system
  node had 11.9 % memory headroom, under the 15 % rule. With the move, and with the cert-manager, Strimzi topic-operator and draft-worker requests added at their kind peaks (D103): memory headroom system 20.8 %, kafka 21.6 %, flink 18.6 %, apps 21.4 %;
- capacity check: `FITS with headroom` (requests against an estimate of allocatable, not use).

Still uncounted (no request): Prometheus' config-reloader (17 to 22 MiB). Counted since the pre-session prep, at the highest peak seen on kind: cert-manager's three Pods (56, 56, 40 Mi), the Strimzi topic-operator (208 Mi) and the draft worker (480 Mi, limit 768 Mi).

## Command order (the runbook is `docs/runbook_session_a.md`; M14 changes in bold)

Before: clean tree at the commit to run; `aws login --profile stream-aml`; `make up`;
`make cloud-preflight`; `make cloud-images-build` (all 10 images, local, free).
1. `make cloud-up PROFILE=min12` (yes, then terraform's yes). The meter starts.
2. `make cloud-images` (pushes 10 images).
3. **`make cloud-llm-secret`** (owner only; the worker spends from the moment the Secret exists).
4. `make cloud-deploy`.
5. `make cloud-model-publish`.
6. `make cloud-replay SETS="dataset=hi_small combined=true maxMessages=120000 from=2022-09-05 pacing.mode=rate pacing.value=3000"` (**one combined Job for the three banks**).
7. `make cloud-report` (PASS or FAIL; **writes `results/M14/eks_session.json`**, not Session A's file).
8. Shots (below), then `make cloud-port-forward` closed.
9. Commit the results, `make cloud-down PROFILE=min12`, `make teardown-check`.

2-hour rule from the runbook still applies.

## Video shot list
1. `kubectl get pods -A` (namespaces aml, kafka, monitoring, cert-manager): all Running/Completed, agent Running after the Secret.
2. `kubectl get nodes -L group`: the six nodes and their groups.
3. Flink UI (`make cloud-port-forward`): the job RUNNING, checkpoints completing.
4. Grafana: the Pipeline dashboard moving during the replay; the Drift dashboard (**its PSI panels will be empty**: no day closes in a 120,000-message slice, shown on kind).
5. Review UI: a case with a **Claude draft** visible (needs the Secret).
6. The reconcile check: the `cloud-report` output with the counts against the local reference (120,000 canonical, 119,017 scores, 65 alerts, 64 cases, 64 case_jobs, 65 audit_log) and PASS.

## OPTIONAL throughput step (written; rehearsed on kind at one low rate; never run on AWS)
`make cloud-throughput` (needs `make cloud-port-forward ONLY=prometheus`; `RATES=3000,6000,10000 DURATION=90 BUDGET=30`): one replay per rate, each on its own UTC day (2022-09-07, 08, 09; `from`/`to`) of `rate x duration` messages; the series stops at the first rate where `tx.canonical`'s lag grows. Per rate it writes (`results/M14/eks_throughput.json`): offered rate, achieved rate (the replayer's own messages/seconds), lag at start and end, lag slope (msg/s), Job duration, the samples. The lag is Flink's `pendingRecords` of the canonical source (the committed group lag saw-tooths with the 30 s checkpoint and is recorded only for reading). "Grows" = slope above 1 % of the offered rate and end above start: a choice, written in the file. A rate where the replayer itself delivers under 90 % of the offered one is flagged `replayer_limited` and says nothing about the pipeline. Run it only if the main session (steps 1 to 7) finished inside its time budget: each rate adds its replay plus a 45 s catch-up watch plus the Job start-up to the meter (about 3 minutes per rate, ESTIMATE from those parameters). No claim beyond "at this rate, over this window, the lag was flat / growing".

## Not done and why
- The key-dependent kind steps (mapping assistant on Bank C, `make kind-llm-secret`, a Claude draft in the UI) were skipped: no key in the environment.
- `make cloud-llm-secret` is yours only.
- AWS was not touched.
- The amd64 images are built (3.39 GB) but have never run.
