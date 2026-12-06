# Walkthrough script and shot list

Updated 2026-12-06 for the three-bank system that ran on EKS on 2026-12-06 (D105). Numbers are read
from `results/` (the headline block in the README and the full table in `docs/results.md`); where a
number is not measured the shot says so. Two takes at most. Nothing here claims what was not measured.

| Time | Show | Say |
|---|---|---|
| 0:00 | Title card, then the architecture diagram from the README | "Real-time anti-money-laundering detection on IBM's synthetic transactions: three simulated banks in three formats, Kafka, Flink, an XGBoost scorer, Claude-drafted cases and an analyst review screen. Every number links to the script that wrote it." |
| 0:15 | **EKS:** `kubectl get nodes` and `kubectl get pods -A` (all pods Running) | "The whole system running on Amazon EKS: six nodes, Kafka, Flink, the scorer, the alert service, Postgres, the Claude worker, the review API and UI, the drift monitor, Prometheus and Grafana." |
| 0:30 | **EKS:** the Flink UI (forward on 18082) with the feature job running | "The same 85 features the batch pipeline computes, in the stream, exactly-once." |
| 0:40 | **EKS:** the Grafana Pipeline dashboard during the replay | "Three banks with three formats stream in. On one laptop the median time to an alert is 2.2 seconds and p99 about 10 seconds; I did not reach p99 under 2 seconds." |
| 0:55 | **EKS:** the review UI, a case with a Claude draft; click a cited transaction | "An alert opens a case; the draft cites transaction IDs. A validator rejects any ID or amount that is not in the evidence: Sonnet's raw drafts had 3 percent ungrounded citations, and after the validator zero. The pattern label stays a low-confidence suggestion." |
| 1:20 | Decide a case, then the Audit tab | "The analyst decides, and the decision is audited. Each bank only sees its own cases: row-level security, 20 of 20 negative controls caught." |
| 1:35 | **EKS:** the `make cloud-report` output, status PASS | "Compared with the same replay run locally, every count is equal: transactions, scores, alerts, cases. The first report was a FAIL on audit rows the Claude worker adds; I fixed the check, and kept both reports." |
| 1:55 | **EKS:** the throughput step output (`results/M14/eks_throughput.json`) | "Offered 1,500, 3,000 and 6,000 messages a second for 90 seconds each: Flink's pending-records gauge stayed at zero. That is the Flink stage only; the scorer's lag grew and drained, so I make no end-to-end throughput claim." |
| 2:15 | Terminal: `ops.fault_injection` run and the reconcile summary | "Twenty fault runs killing the Flink task manager, the scorer, the alert service and the connectors: zero lost alerts, zero extra." |
| 2:30 | `connectors/banks/bank_c.yaml`, then `make onboard-check` | "A third bank, in a new format with Spanish field names, onboarded by configuration: 4 config files and 0 code changes. It was a guided walkthrough, so I did not time it." |
| 2:45 | The README headline table | "Features are bit-identical across Spark and Flink; on 35.9 million unseen transactions, at the rules' alert volume the model caught 7.1 times the laundering with 97 percent fewer false positives. The limitations are in the README too." |

**Shots to prepare:** the EKS session (cluster up) for the five EKS shots; `make demo` (or the saved
run) as a fallback for the UI; one saved terminal capture for the fault runs
(`results/M08/summary.json`). The cluster was torn down on 2026-12-06; the EKS shots exist only if
they were recorded during the session (the owner's recordings, not in this repository).
**Do not say:** "accuracy", "beats the published GNN", "sustained throughput on EKS" (only the Flink
stage was measured), "onboarded in N minutes" (not measured), "nightly retraining".

## AWS console shots still to take (before `make cloud-glue-down`)
Record these before anyone runs `make cloud-glue-down` or the SageMaker teardown; they delete the warehouse and the job history. The Glue stack still existed on 2026-12-06 (`results/M14/glue_bucket_check.json`).
1. **Athena:** the row-count query over the HI-Large tables (`aml_hi_large.raw_transactions` and `aml_hi_large.features_tx`, workgroup `stream-aml`): 179,702,229 rows each, 225,546 laundering in the raw table (`results/M09/hi_large/glue_validate.json` has the queries).
2. **Glue:** the job run history of the `aml-features` job with its runtime (the write stage was 2,445 s, `results/M09/hi_large/glue_features_result.json`).
3. **S3:** the warehouse size in the Glue bucket (`stream-aml-glue-<account>`, about 233 GiB at the last check, `results/M09/aws_cost.json` and `make teardown-check`).
4. **SageMaker:** the job history of the training job (`aml-xgb-hi-medium-20261205-091549`) and the two scoring jobs (`aml-score-hi-large-20261205-100944` for L and S, `aml-score-hi-large-T-20261205-170647` for T), with their billable seconds (`results/M12/hi_large/`, `results/M13/hi_large/`).
