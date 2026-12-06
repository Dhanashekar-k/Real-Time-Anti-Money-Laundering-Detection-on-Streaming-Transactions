# Design decisions: the thought process

Ten decisions that shaped the system, each as problem, options considered, choice, evidence and cost. The full log is [`decisions.md`](decisions.md); this page is the short version and every claim in it is a sentence from that log or a number from the named result file. Test numbers are the tail-free ("fair") ones unless a label says otherwise: the last days of each test split are a sparse generator artifact (D36), so an all-test figure is always labelled "(all-test, includes the sparse final days, D36)".

## 1. Three banks with different formats, replayed from the lake ([D57](decisions.md), [D87](decisions.md), [D88](decisions.md))

- **Problem:** a pipeline that reads one file format proves nothing about onboarding a customer. It needs several banks with different formats and a way to add one without touching code.
- **Options:** one merged ingest process; one connector per bank on the default Kafka partitioner; one connector per bank writing only its own range of `tx.canonical` partitions, described by a YAML mapping.
- **Choice:** the third. Bank A is CSV, Bank B is JSON, Bank C is a semicolon CSV with Spanish column names. The default partitioner put every bank in every partition and every event-time inversion was cross-bank (D18, D57), which a larger out-of-orderness bound cannot fix.
- **Evidence:** [`results/M04/hi_small/skew_after_repartition.json`](../results/M04/hi_small/skew_after_repartition.json) (0 inversions, 12 of 12 partitions single-bank); [`results/M10/onboarding_config_only.json`](../results/M10/onboarding_config_only.json) (the Bank C commit changed 4 config files and 0 code files).
- **Cost:** the audit before the clock found one blocker (no free `tx.canonical` partitions), fixed generically and listed as platform fixes (D88). Partition ranges are fixed, so a hot partition exists (D57). Bank C's format comes from the same manual as the engine, and the onboarding was a guided walkthrough with no minutes recorded (D98, see [`limitations.md`](limitations.md)).

## 2. Per-account legs and event-time order ([D02](decisions.md), [D18](decisions.md))

- **Problem:** window features are defined on event time per account, but keying Kafka by sender does not order an account's incoming transfers.
- **Options:** key by sender and accept arrival order; a large out-of-orderness bound (measured in D18: it would have to exceed a skew that grows with replay speed, and an hour of bound delays every output by an hour); split each transaction into two legs.
- **Choice:** each transaction becomes an OUT leg and an IN leg, each account buffers legs until the watermark passes and processes them in `(event_ts_ms, tx_id)` order, and the halves are joined back by `tx_id`.
- **Evidence:** [`results/M04/hi_small/parity.json`](../results/M04/hi_small/parity.json): all 5,078,345 rows equal Spark's table, with 0 missing, 0 extra and 0 duplicate rows, so no leg was dropped as late and no half was orphaned.
- **Cost:** state for pending legs and latency of at least the out-of-orderness bound divided by the replay speed (D02). The p99 tail sits in the windowing stage (connector to features p99 8.6 to 9.6 s in every cell, [`latency_matrix.json`](../results/M05/hi_small/latency_matrix.json)); its cause was not established (D20).

## 3. One feature spec, two engines, a bit-for-bit parity gate ([D56](decisions.md))

- **Problem:** training features and serving features computed by different code drift apart without anyone noticing.
- **Options:** one engine for both; two engines with a tolerance gate (the manual's 99.9%); two engines with a bit-for-bit gate.
- **Choice:** `features/spec.yaml` is implemented twice (Spark reference, Flink job) and the gate is 100% of rows equal bit for bit. A 99.9% gate would admit about 5,000 wrong rows of 5,078,345 without a cause, and a float tolerance hides the bug it is meant to find (D56).
- **Evidence:** [`results/M04/hi_small/parity.json`](../results/M04/hi_small/parity.json) (85 features, 5,078,345 rows, EOS, 5 s checkpoints); on HI-Large, a spot check of 1,000 transactions x 85 features against the Glue table found 0 mismatches ([`spot_check.json`](../results/M09/hi_large/spot_check.json)).
- **Cost:** exact money (int64 cents, one implementation, D05) and canonicalised `log10` features (D42). The full-table parity run was done on HI-Small only, not on HI-Large, and no parity claim is made for the three-bank replays (D87 b).

## 4. Exactly-once against at-least-once, measured ([D03](decisions.md), [D20](decisions.md), [D58](decisions.md))

- **Problem:** exactly-once output costs latency (a transactional sink publishes at checkpoint completion); is it worth it?
- **Options:** EOS or ALO, each at 1, 5 and 10 s checkpoints, run through one latency matrix and kill-and-restart runs.
- **Choice:** EOS with 1 s checkpoints as the default (D20), on semantics, not latency.
- **Evidence:** [`results/M04/hi_small/restart.json`](../results/M04/hi_small/restart.json) (EOS passed 5 of 5 restarts, 0 lost, 0 duplicate; the one ALO run had 75,593 duplicates and 311,528 missing rows, which did not reproduce); [`results/M05/hi_small/latency_matrix.json`](../results/M05/hi_small/latency_matrix.json) (EOS 1 s p50 2,197 ms and p99 10,320 ms; ALO 5 s p50 1,499 ms and p99 9,978 ms); 20 of 20 fault-injection runs lost, added or duplicated nothing ([`results/M08/summary.json`](../results/M08/summary.json)).
- **Cost:** about 0.7 s of median latency (D20). No configuration met p99 of 2 s. The ALO row loss is still unexplained (D58), so ALO is not offered. The EKS runs use 30 s checkpoints (S3 writes are billed), not the local 1 s or 5 s.

## 5. Gradient-boosted trees over GNNs, no accuracy, the tail-free test as primary, a tuned rules baseline ([D36](decisions.md), [D38](decisions.md), [D52](decisions.md))

- **Problem:** which model family fits per-transaction scoring inside a stream, and how to report it honestly on a split that is almost all negative.
- **Options:** a GNN (published HI-Small F1 up to 75.81, offline); graph-feature boosting (GFP+XGBoost 63.23); XGBoost on 85 per-account window features that the stream can compute. Reporting: accuracy, all test rows, or the test without the sparse tail.
- **Choice:** XGBoost on the streamable features; no accuracy anywhere; the tail-free test is primary; the baseline is a rule set tuned on train only (R5, the best of the rule set and the best single rule on validation F1, D38).
- **Evidence:** [`results/M02/hi_small/metrics.json`](../results/M02/hi_small/metrics.json): tail-free F1 0.4877 for the champion against 0.0445 for R5, paired-bootstrap delta F1 +0.4432 [+0.4127, +0.4705]; the comparison with the papers is in [`published_baselines.md`](published_baselines.md).
- **Cost:** on the tail-free HI-Small test the model is below both GFP boosting baselines and every GNN row except plain GIN (published_baselines.md); thresholds and splits differ, so the comparison is indicative. The sparse tail holds 36% of the test laundering rows in 0.11% of its rows (D36), which is why the all-test F1 (0.6309, all-test, includes the sparse final days, D36) is not a claim against the papers.

## 6. Evidence cut at the alert time, no labels in prompts ([D07](decisions.md), [D26](decisions.md), [D64](decisions.md))

- **Problem:** a case draft must not be able to cite the future, a label or a real account id.
- **Options:** a graph database for evidence (Neo4j, dropped: no new claim and one more stateful service); reading the case store; reading the lake (DuckDB/PyIceberg) up to the alert time with no label or split column.
- **Choice:** the third, plus account aliasing (`ACCT-n`) before any model call. `is_laundering`, pattern data and `split` never enter topics, features, evidence or prompts; the tests are in [`tests/leakage/`](../tests/leakage/) (for example `test_future_invariance.py`: features of the past are bit-identical when the future is permuted, replaced or dropped).
- **Evidence:** [`results/M06/hi_small/dod.json`](../results/M06/hi_small/dod.json) (leakage and evidence tests green; no real account id in model traffic).
- **Cost:** the evidence is capped at 150 edges per case (D64); about a third of validation cases truncate (195 of 552 in [`edge_distribution_val.json`](../results/M06/hi_small/edge_distribution_val.json)), second-ring edges are ranked by amount, and pattern accuracy on hub cases is much lower than on the rest ([`agent_eval.json`](../results/M06/hi_small/agent_eval.json)).

## 7. A validator between the model and the analyst: measure raw, then enforce ([D11](decisions.md), [D30](decisions.md), [D66](decisions.md))

- **Problem:** a draft that cites a transaction, account or amount that is not in the evidence is worse than no draft.
- **Options:** trust the model; an LLM judge; a deterministic validator on the structured output, with at most one retry. Policies compared on the same 200 cases: Haiku with a retry, Sonnet only, a Haiku-to-Sonnet cascade.
- **Choice:** one structured-output call, a deterministic validator, at most one retry, and `sonnet_only` as the policy (`config/agent.yaml`, D66). Hallucination is measured on the raw first attempt, with intervals, before the validator is applied.
- **Evidence:** [`results/M06/hi_small/agent_eval.json`](../results/M06/hi_small/agent_eval.json): first drafts the validator rejects, Haiku 59 of 200, Sonnet 6 of 200, Opus 4 of 60; after the validator, 0 ungrounded of 10,700 cited items (`sonnet_only`, what the analyst sees).
- **Cost:** `sonnet_only` is the dearest policy in the eval; the cascade kept Haiku's labels (D66). The validator checks citations, not reasoning: the pattern label stays a low-confidence suggestion (Sonnet 35.8% macro accuracy on well-covered cases, 16 of 50 false positives given a pattern), and a vague unsupported claim passes. 30 injection attacks were run once each, and the strict pass rate is below 30 of 30 for every model.

## 8. Tenant isolation in the database, not the API ([D28](decisions.md), [D69](decisions.md))

- **Problem:** a bank's analysts must not see another bank's cases, and an API bug must not be able to break that.
- **Options:** a `WHERE bank_id` in every API query; a schema per bank (stronger, heavier to operate); Postgres row-level security with the API connecting as a role that cannot bypass it.
- **Choice:** row-level security. The API connects only as `aml_api`, only through `tenant_tx`, which sets `app.bank_id`, `app.role` and `app.user_id` with bound parameters; the services run as a separate role. It fails closed when no tenant is set.
- **Evidence:** [`results/M07/hi_small/isolation.json`](../results/M07/hi_small/isolation.json): 32 of 32 checks passed on Postgres 17.12 and 20 of 20 negative controls (a deliberately broken rule) caught.
- **Cost:** there is no authentication: names are typed, so the rules stop a mistake and a second spelling of a name, not a person who types another name (D69). A review of the first 2.3 draft found three holes before the owner's diff review (D69). `make test-rls` needs the compose stack, so CI does not run it.

## 9. A promotion gate whose tolerance sits inside retraining noise ([D71](decisions.md), [D72](decisions.md), [D73](decisions.md))

- **Problem:** the gate lets a challenger be at most 0.002 PR-AUC and 0.005 F1 below the champion. Is that tolerance bigger than the noise from retraining with another seed?
- **Options:** keep one-seed comparisons; widen the tolerance to twice the measured noise (the fallback in D73); compare the mean of five challenger seeds against the champion (rule 2); a paired bootstrap on both sides (future work).
- **Choice:** rule 2 (mean of seeds 0 to 4), committed before the noise was measured, tolerances unchanged, and the limits written down (D73).
- **Evidence:** [`results/M07/hi_small/retrain_noise.json`](../results/M07/hi_small/retrain_noise.json), 10 seeds on the gate set: PR-AUC std 0.0119 against a tolerance of 0.002; F1 std 0.0121 against 0.005. The no-change control (a retrain that adds nothing) passes PR-AUC (margin +0.0002) and fails F1 (margin -0.0129).
- **Cost:** the fix is incomplete. A rejection under rule 2 does not show that new rows hurt; the champion's thresholds and tree count were tuned on the gate set, which favours it by construction (D73, size not measured); and the rule was written after two rejections had been seen (post hoc, disclosed). The loop was run once with a synthetic decision and rejected; nothing was promoted.

## 10. The cloud under Free-plan limits: Glue not EMR, SageMaker for training and scoring, EKS with no NAT or load balancer, kind first, tear everything down ([D22](decisions.md), [D78](decisions.md) to [D84](decisions.md), [D90](decisions.md), [D100](decisions.md) to [D105](decisions.md))

- **Problem:** the account is on the Free plan: EMR and MSK are not available, EC2 and EKS node types are limited, the vCPU quota is 16, and SageMaker training quota exists only for GPU instances.
- **Options:** upgrade to the Paid plan (D22, kept as a fallback); EMR (not available); self-managed Spark.
- **Choice:** Spark on AWS Glue 5.1 with the same code as local (D23); SageMaker for training and for scoring HI-Large (the CPU recipe on a GPU instance, scoring on `ml.t3.xlarge`); EKS `min12` (6 nodes, 12 vCPUs) with no NAT gateway and no LoadBalancer service (port-forwarding instead), every release rehearsed on a local kind cluster first (D103 found a Grafana OOM kill and an over-committed system node before the M14 EKS session), and `make cloud-down` plus `make teardown-check` after each session.
- **Evidence:** [`results/M14/eks_session.json`](../results/M14/eks_session.json) (three-bank system on EKS equal to the local run, PASS, after a first FAIL kept in [`eks_session_first_report.json`](../results/M14/eks_session_first_report.json)); [`results/M09/hi_large/glue_features_result.json`](../results/M09/hi_large/glue_features_result.json) (179,702,229 rows x 85 features).
- **Cost:** Kafka keeps one copy of each message on `min12` and about 30% of HI-Large per topic (D81, D101). Throughput on EKS is a Flink-stage figure only (D105). Teardown-check was wrong in both directions at first (D105), and the Glue bucket still holds noncurrent shuffle versions (D105). The AWS cost file predates M12 to M14 and is account-wide, not this project's share.

## What I cut and why

- **Airflow and loops 2 to 4 ([D72](decisions.md)).** The owner asked for the smallest real loop. Retraining, the gate and approvals are run by hand; there is no nightly schedule. The gate's own flaw (decision 9) was found by running the loop once.
- **EKS Session B, the rate ladder ([D89](decisions.md)).** Not run, by the owner's decision of 2026-12-04, so no EKS throughput was claimed. M14 later added a throughput step on the Flink stage only (3 rates, 90 s each, D105), not the full ladder.
- **The analyst triage study.** The protocol and tooling were built and committed before any session ([`triage_study.md`](triage_study.md)); no session was run, so its results file was never written and its rows say TBD (not measured). No decision entry records why; it is the last step of D87 (g)'s order of human steps and it was not reached.
- **The timed onboarding of Bank C ([D98](decisions.md)).** Run as a guided walkthrough with Claude's help, so no clock was kept and the minutes are neither measured nor claimed. What is claimed is the diff: 4 config files, 0 code files ([`onboarding_config_only.json`](../results/M10/onboarding_config_only.json)). The runbook is [`onboarding.md`](onboarding.md).
