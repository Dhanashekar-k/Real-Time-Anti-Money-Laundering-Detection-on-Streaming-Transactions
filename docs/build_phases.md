# How it was built: phases and milestones

The plan was 12 milestones (M00 to M11) grouped into 7 phases, written in [`../manual/07_phases_and_cloud_plan.md`](../manual/07_phases_and_cloud_plan.md) with the schedule and cut list in [`../manual/05_schedule_and_cut_list.md`](../manual/05_schedule_and_cut_list.md). Three extensions (M12 to M14) were added afterwards. This page says what each phase was meant to deliver, what was built, which file holds the result, which branch it was done on, and what changed from the plan.

Rules for this page: a number appears only if it is in a file under [`../results/`](../results/) or in [`decisions.md`](decisions.md); model numbers are the tail-free test numbers (the sparse final days of each dataset are left out, D36); the model details are in [`models.md`](models.md) and every result is in [`results.md`](results.md). The decision entries are named D-numbers, for example D72, in [`decisions.md`](decisions.md).

**Branches.** Each milestone was developed on a branch and the branches are all ancestors of `main` (the history is linear: no merge commits). Some milestones have no branch of their own; the table says where their commits are.

## The phases

| Phase | Milestones | Goal (from the plan) | What was built | Key result file | Branch | Status |
|---|---|---|---|---|---|---|
| **P0 Foundation and guardrails** | M00 | One command starts everything locally and nothing in AWS can surprise you | Docker Compose stack with profiles, Makefile (later milestones as failing stubs), uv workspace on Python 3.11, CI, Terraform bootstrap (state bucket with a lockfile, budgets), the Claude Code guardrails | [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) (M00 measures nothing, so there is no `results/` file) | no own branch; its commits are the base of `m01-lakehouse` | Done |
| **P1 Batch lakehouse and model** | M01, M02 | Raw CSVs into a correct, leakage-proof training table and a model that beats rules | HI-Small and HI-Medium in Iceberg, FX freeze, money helper, patterns, temporal split; the feature oracle and the Spark features (85 features); rules baseline; XGBoost champion in MLflow; the published-baseline comparison | [`results/M02/hi_small/metrics.json`](../results/M02/hi_small/metrics.json) | `m01-lakehouse` (holds M00, M01 and M02) | Done |
| **P2 Streaming feature pipeline** | M03, M04 | The same features as P1, computed live from the banks' streams, exactly once | Replayer, config-driven connectors with a dead-letter topic, `tx.canonical` (Avro); the Flink feature job; the parity gate and the restart test | [`results/M04/hi_small/parity.json`](../results/M04/hi_small/parity.json) | `m03-ingestion`, `m04-flink-features` | Done |
| **P3 Scoring, alerting, tenancy** | M05 | Every transaction gets a score with a model version; alerts become cases exactly once; each bank sees only its own | Scorer with SHAP and an attested model, alert service with a transactional outbox, per-bank thresholds, the latency matrix; the row-level-security design (D28; the contract was finished in M07, D69) | [`results/M05/hi_small/latency_matrix.json`](../results/M05/hi_small/latency_matrix.json) | `m05-scoring-alerting` | Done; the 2 s p99 latency target was not met (D20) |
| **P4 AI and humans in the loop** | M06, M07 | An LLM that explains, humans who decide, a system that learns from both, measured | Evidence builder with account aliasing, Claude draft worker and the validator, the test-period agent evaluation; decisions, the label-delayed training set, retrain and promotion gate; Postgres row-level security | [`results/M06/hi_small/agent_eval.json`](../results/M06/hi_small/agent_eval.json) | `m07-review-ui` (holds M06 and M07); the review API and UI were built in M10 on `m10-fde-validation` | Done with cuts: a minimum closed loop, no loops 2 to 4, no Airflow (D72) |
| **P5 Reliability and cloud scale** | M08, M09 | No data lost under failure, drift detected, real volume on AWS for a known cost | 20 fault-injection runs reconciled against a golden run, dashboards, drift monitor; HI-Large on AWS Glue; the whole pipeline on EKS (Session A), Terraform and Helm, teardown check | [`results/M08/summary.json`](../results/M08/summary.json), [`results/M09/hi_large/glue_features_result.json`](../results/M09/hi_large/glue_features_result.json), [`results/M09/eks_session_a.json`](../results/M09/eks_session_a.json) | `m08-reliability`, `m09-cloud-scale`; later M09 records were committed on `m11-polish` | Done; Session B (the rate ladder) was not run (D89) |
| **P6 FDE validation and packaging** | M10, M11 | Prove the forward-deployed-engineer claims and make everything findable | Bank C onboarded by config; the mapping assistant; the triage study protocol; review API and UI; README, generated results page, `make demo` | [`results/M10/onboarding_config_only.json`](../results/M10/onboarding_config_only.json), [`results/M11/demo_timing.json`](../results/M11/demo_timing.json) | `m10-fde-validation`, `m11-packaging`, `m11-polish`, `m11-polish-2` (the Bank C commit `14dc419` is on `m14-eks-full`) | Partly: onboarding done as a guided walkthrough with no timing (D98); the triage study was not run |

### Extensions (not in the manual)

| Extension | Milestone | Goal | What was built | Key result file | Branch | Status |
|---|---|---|---|---|---|---|
| **SageMaker** | M12 | Train the HI-Medium recipe on SageMaker and score HI-Large | `infra/terraform/sagemaker`, a job launcher, training on `ml.g6.4xlarge`, a match check, scoring and a cross-evaluation on HI-Large | [`results/M12/hi_large/cross_eval.json`](../results/M12/hi_large/cross_eval.json), [`results/M12/hi_large/match_check.json`](../results/M12/hi_large/match_check.json) | `m12-sagemaker` | Done; the match check failed, so two models (L and S) were kept (D92, D93) |
| **Tuning, model T** | M13 | A tuned model, with the protocol written before any trial | Optuna study on HI-Medium validation, a confirmation over five seeds, one guarded HI-Medium test read, T-only scoring of all of HI-Large on SageMaker | [`results/M13/hi_large/cross_eval.json`](../results/M13/hi_large/cross_eval.json) | `m13-tuning` | Done; the confirmation passed (D96) |
| **Whole system on EKS** | M14 | The complete three-bank system on Kubernetes, rehearsed free on kind first | Helm releases for every service, banks taken from `config/banks.yaml`, kind rehearsals, an EKS session on the 6-node `min12` profile, a Flink-stage throughput step | [`results/M14/eks_session.json`](../results/M14/eks_session.json) | `m14-eks-full` | Done; first report FAILED on one count, fixed and re-run PASS; throughput is Flink-stage only (D105) |

The packaging pass that wrote these documents is M15 (branch `m15-packaging`).

## Milestone by milestone

Each milestone has its plan in [`../manual/milestones/`](../manual/milestones/) (M00 to M11; M12 to M14 have no manual file, their protocols are written in the decision log) and its decisions in [`decisions.md`](decisions.md).

### M00: Foundation
- Plan: [`M00_foundation.md`](../manual/milestones/M00_foundation.md). Compose profiles `core`, `stream`, `ml`, `obs` and `apps`; Makefile; uv workspace; CI; Terraform bootstrap root (state bucket, budgets).
- Decisions: D16 (the Free-plan account and its quotas), D31 to D35 (naming, the local stack, bootstrap, the guard hook that blocks volume-deleting commands, region us-east-2).
- Result: no measurement; the evidence is that CI and `make test` run.

### M01: Data into Iceberg
- Plan: [`M01_data_lakehouse.md`](../manual/milestones/M01_data_lakehouse.md). CSV to Iceberg with a stable total order `(event_ts_ms, tx_id)`, a frozen FX table, exact money in USD cents, the patterns table, a time-based split. Write-ups: [`eda_hi_small.md`](eda_hi_small.md), [`eda_hi_medium.md`](eda_hi_medium.md).
- Decisions: D17 (split boundaries), D36 (FX freeze, exact ids, money, patterns, and the sparse final days), D37 (big data on the external SSD).
- Result: `results/M01/hi_small/ingest.json` records 5,078,345 rows and 5,177 laundering transactions.

### M02: Features and model
- Plan: [`M02_features_and_model.md`](../manual/milestones/M02_features_and_model.md). The feature spec and its owner-written oracle, golden vectors, Spark features, the rules baseline, XGBoost with MLflow, thresholds, a test set read once and logged; the comparison with published results is in [`published_baselines.md`](published_baselines.md).
- Decisions: D38 (evaluation protocol), D39 to D43 (feature details), D44 to D52 (what was run and measured, the champion of record v3 in D46, one champion alias per dataset in D50, how results are reported in D52).
- Result: [`results/M02/hi_small/metrics.json`](../results/M02/hi_small/metrics.json), with [`results/M02/hi_medium/metrics.json`](../results/M02/hi_medium/metrics.json) for HI-Medium.

### M03: Replayer, two banks, connectors
- Plan: [`M03_streaming_ingestion.md`](../manual/milestones/M03_streaming_ingestion.md). The replayer renders Bank A as CSV and Bank B as JSON from the lake with no labels; one YAML per bank maps its format to the canonical Avro record; bad records go to `tx.dlq` ([`runbook_dlq.md`](runbook_dlq.md)).
- Decisions: D53 (scan order, serializer, rendering from minor units), D54 (results layout and how rates are reported), D57 (each bank writes only its own range of `tx.canonical` partitions).
- Result: [`results/M03/hi_small/ingest_reconcile.json`](../results/M03/hi_small/ingest_reconcile.json).

### M04: Flink feature job
- Plan: [`M04_flink_features.md`](../manual/milestones/M04_flink_features.md). Dedupe, legs per account, event-time order, window features, join of the halves, exactly-once or at-least-once sink; owner-written keyed functions.
- Decisions: D18 (watermarks), D55 (state backend: RocksDB after the heap backend ran out of memory 11 s into a parity run), D56 (results layout and the parity gate), D58 (an at-least-once restart run that lost rows and did not reproduce; the cause is unresolved).
- Result: [`parity.json`](../results/M04/hi_small/parity.json): 85 features on 5,078,345 transactions, 100.0% of rows bit-for-bit equal to Spark, 0 missing, 0 extra, 0 duplicates; [`restart.json`](../results/M04/hi_small/restart.json): 5 exactly-once runs with a killed TaskManager, all exact (read in D58).

### M05: Scorer, alert service, latency
- Plan: [`M05_scoring_alerting.md`](../manual/milestones/M05_scoring_alerting.md). Scorer with SHAP and an attested model, hot swap, per-bank thresholds in Postgres, the alert, case and outbox job in one transaction, a latency matrix ([`latency.md`](latency.md)).
- Decisions: D20 (default delivery mode and how the latency was read), D59 (design choices, results and deviations), D60 (a threshold is tied to the model it was tuned for).
- Result: [`latency_matrix.json`](../results/M05/hi_small/latency_matrix.json); D20 reads it as p50 2.2 s and p99 10.3 s for exactly-once with 1 s checkpoints on one laptop, and says the 2 s p99 target was not met in any configuration.

### M06: Case agent
- Plan: [`M06_case_agent.md`](../manual/milestones/M06_case_agent.md). Evidence cut at the alert time with aliased accounts, the structured Claude call, the owner-written validator, a frozen prompt, and a test-period evaluation ([`agent_eval.md`](agent_eval.md)).
- Decisions: D11 (one call, a validator and at most one retry), D26 (aliasing), D30 (hallucination measured before the validator), D61 to D65 (design, evidence cap, smoke results and the prompt freeze), D66 (the evaluation, and the policy `sonnet_only`), D68 (only a person accepts a commit into the provenance list).
- Result: [`results/M06/hi_small/agent_eval.json`](../results/M06/hi_small/agent_eval.json).

### M07: Decisions, retrain, promotion gate
- Plan: [`M07_review_ui_feedback.md`](../manual/milestones/M07_review_ui_feedback.md). Built as the minimum closed loop: a decision write, a label-delayed training set, `make retrain`, a promotion gate, and the row-level-security contract; a failing challenger was rejected and the champion stayed.
- Decisions: D28 (tenant isolation with row-level security), D69 (contract 2.3, the database rules), D70 (test-period access gate), D71 (recipe and gate), D72 (what was cut: UI, API, loops 2 to 4, Airflow), D73 (the gate's tolerance sat inside retraining noise, so rule 2 averages five seeds).
- Result: [`retrain_noise.json`](../results/M07/hi_small/retrain_noise.json) and [`isolation.json`](../results/M07/hi_small/isolation.json) (32 checks, 20 negative controls, all 20 caught).

### M08: Reliability and observability
- Plan: [`M08_reliability_observability.md`](../manual/milestones/M08_reliability_observability.md). Fault injection, the reconciliation with an owner-written comparison, a golden run, the Pipeline dashboard, and a drift monitor with an induced-shift experiment. Bugs found on the way: [`incidents.md`](incidents.md).
- Decisions: D29 (drift by PSI against a per-model baseline, no automatic retrain), D85 (metrics, dashboard, injector), D86 and its three updates (chaos replay speed, drift rules and scope).
- Result: [`summary.json`](../results/M08/summary.json): 20 of 20 runs passed, with lost 0, extra 0, duplicate cases 0 and score mismatches 0 in every run.

### M09: AWS, Glue and EKS
- Plan: [`M09_aws_scale_run.md`](../manual/milestones/M09_aws_scale_run.md). Part A: HI-Large on AWS Glue 5.1. Part B: Terraform for the cluster, images, Helm charts, a free rehearsal on kind, and Session A on EKS; a teardown check.
- Decisions: D23 and D24 (Glue not EMR, Free-plan node types), D74 to D80 (the Glue stage, hot-account slicing, the HI-Large run), D81 to D84 (the scale cluster, images, charts, Kafka retention, teardown-check).
- Results: [`glue_features_result.json`](../results/M09/hi_large/glue_features_result.json) (179,702,229 distinct `tx_id`), [`spot_check.json`](../results/M09/hi_large/spot_check.json) (1,000 sampled rows, 0 mismatches), [`eks_session_a.json`](../results/M09/eks_session_a.json) (PASS, two banks, 120,000 messages, counts equal to the local run). Runbook: [`runbook_session_a.md`](runbook_session_a.md).

### M10: Bank C and the validation study
- Plan: [`M10_fde_validation.md`](../manual/milestones/M10_fde_validation.md). A platform audit for two-bank assumptions (D88), then Bank C onboarded with its own YAML, a registry entry, topics, a connector and thresholds ([`onboarding.md`](onboarding.md)); the mapping assistant; the triage study protocol ([`triage_study.md`](triage_study.md)); the review API and UI.
- Decisions: D87 (protocol, written before any platform change), D88 (audit and fixes), D98 (the onboarding was a guided walkthrough, not timed), D99 (`make topics` reads banks from the registry), D104 (the mapping assistant passed `onboard-check` and was wrong on four account and key fields in all 1,000 records).
- Result: [`onboarding_config_only.json`](../results/M10/onboarding_config_only.json): the onboarding commit changed 4 config files, 3 results files and 0 code files. T10's minutes are not measured (D98).

### M11: Packaging
- Plan: [`M11_packaging.md`](../manual/milestones/M11_packaging.md). The generated results page (`make results`), `make demo` from a clean clone ([`demo.md`](demo.md)), a pre-publication scan, resume numbers ([`numbers.md`](numbers.md)).
- Decisions: no D-entry is specific to M11; D89 was written during it (the EKS throughput row).
- Result: [`demo_timing.json`](../results/M11/demo_timing.json): `make demo` took 842.8 s (14.0 minutes) with warm caches against a 1,800 s budget; a cold run was not measured.

### M12: SageMaker (extension)
- No manual file. Protocol written before any HI-Large label was read (D90) and build notes (D91); a SageMaker infrastructure root, training the HI-Medium recipe on `ml.g6.4xlarge`, scoring HI-Large.
- The match check against the local champion failed (D92), which stopped the HI-Large scoring; D93 then keeps two models, L (local) and S (SageMaker), neither preferred; D94 has both scored and evaluated on HI-Large, and records the missing job logs and their cause.
- Results: [`match_check.json`](../results/M12/hi_large/match_check.json), [`cross_eval.json`](../results/M12/hi_large/cross_eval.json).

### M13: Tuning and model T (extension)
- No manual file. D95 (protocol, written after the HI-Large labels were read for L and S and before any trial): an Optuna study on HI-Medium validation PR-AUC, 40 trials (14 complete, 26 pruned in [`tuning.json`](../results/M13/hi_medium/tuning.json)), best trial 24.
- D96: the confirmation over seeds 0 to 4 passed ([`confirm.json`](../results/M13/hi_medium/confirm.json)); T is seed 4, its thresholds come from HI-Medium validation, with one guarded HI-Medium test read; all 179,702,229 rows of HI-Large were scored on SageMaker ([`scoring_instances.json`](../results/M13/hi_large/scoring_instances.json)).
- D97: on the 35,900,253 tail-free HI-Large test rows, T reaches laundering F1 0.587 against 0.043 for the rules baseline, with HI-Medium-validation thresholds ([`cross_eval.json`](../results/M13/hi_large/cross_eval.json); the all-test numbers are in the same file and in [`results.md`](results.md)).

### M14: The whole system on EKS (extension)
- No manual file. D98 to D105. Helm releases for the draft worker, review API and UI, drift monitor, dashboards and monitoring; banks come from `config/banks.yaml` (D100); the Kafka disk budget for three banks (D101); Bank C on Kubernetes (D102).
- Kind rehearsals (D103): [`kind_rehearsal.json`](../results/M14/kind_rehearsal.json) and [`kind_full.json`](../results/M14/kind_full.json); counts equal to a local reference run, Grafana sizing found by an out-of-memory kill, the draft worker run with the key.
- EKS session (D105, [`eks_session.json`](../results/M14/eks_session.json), plan in [`eks_session_m14_plan.md`](eks_session_m14_plan.md)): 120,000 messages, 119,017 scores, 65 alerts, 64 cases, equal to the local reference; the first report failed on `audit_log` (the draft worker's own rows) and is kept ([`eks_session_first_report.json`](../results/M14/eks_session_first_report.json)); 15 drafts accepted, 2 first attempts rejected by the validator and passed on retry; throughput measured at the Flink stage only ([`eks_throughput.json`](../results/M14/eks_throughput.json)).

## What changed from the plan

- **M09 before M08.** The plan put M08 (reliability) before M09 (cloud), in week 4 of [`../manual/05_schedule_and_cut_list.md`](../manual/05_schedule_and_cut_list.md). In the history the order is the other way round: the tip of `m09-cloud-scale` (2026-12-04 00:04) is an ancestor of the tip of `m08-reliability` (2026-12-04 15:59), and no commit between `m07-review-ui` and the tip of `m09-cloud-scale` mentions M08. The Glue stage and the cloud code were built first; some later M09 records (the cost record) were committed on `m11-polish`. No decision entry records the reason for the swap.
- **Airflow was cut (D72).** The plan had a nightly `train_nightly` DAG; the public tree has no Airflow (the DAGs, the compose service and its database were removed). Retraining is `make retrain`, run by hand, and the review API and UI, planned for M07, were built in M10 (D72 records them as M10 debt; the commits are on `m10-fde-validation`). Loops 2 to 4 of the human-in-the-loop design were cut (D72), and the drift experiment does not measure recovery (D29).
- **The Haiku-then-Sonnet cascade was dropped.** The draft worker's policy is `sonnet_only` (D66).
- **Session B (the EKS rate ladder) was skipped (D89), then a Flink-stage throughput step was done in M14 instead.** The plan was to step from 5,000 to 40,000 tx/s on EKS and report the highest rate with flat lag. Session B was not run. In M14 the replayer offered 1,500, 3,000 and 6,000 msg/s for 90 s each; Flink's `pendingRecords` stayed 0 at all three, but the scorer's committed lag reached 186,308 at the top rate and was 0 again after 45 s. The claim is limited to the Flink stage; there is no end-to-end throughput claim (D105, [`eks_throughput.json`](../results/M14/eks_throughput.json)).
- **The triage study was deferred.** The protocol is written and committed ([`triage_study.md`](triage_study.md)) and the study database can be built, but no session was run and `triage_summary.json` was never written; [`results.md`](results.md) shows the row as not measured. No decision entry records the deferral; D98 covers only Bank C's timing.
- **Bank C was a guided onboarding, with no timing (D98).** The plan (D87) was a timed solo run counting code changes. It was a walkthrough in which Claude helped write the mapping, so the minutes are not measured and not claimed; what is claimed is 4 config files and 0 code files in the onboarding commit, judged by D87(a)'s definition. The mapping assistant was run on Bank C afterwards (D104) and its mistakes were caught only by comparing with the owner's YAML.
- **M12 to M14 were added.** The plan ended at M11, with HI-Large model training on its "Won't" list. M12 and M13 train on HI-Medium and score HI-Large on SageMaker; M14 puts the three-bank system on EKS, which the plan had as a two-bank Session A.
