# 3-minute walkthrough script

Adapted to what exists on 2026-12-05. Numbers are read from `results/` (generated table:
`docs/results.md`); where a result does not exist yet the shot is marked **TBD** and is filmed after
the measurement. Two takes at most. Nothing here claims what was not measured.

| Time | Show | Say |
|---|---|---|
| 0:00 | Title card, then the architecture diagram from the README | "Real-time anti-money-laundering detection on IBM's synthetic transactions: two simulated banks, Kafka, Flink, an XGBoost scorer, Claude-drafted cases and an analyst review screen. Everything here is measured, and every number links to the script that wrote it." |
| 0:15 | Grafana Pipeline dashboard while `make demo`'s replay runs (or the saved screenshot `results/M08/pipeline_dashboard.png`) | "Two banks with different formats stream in. On one laptop it sustained about 4,000 messages a second with flat lag. Median time to an alert is 2.2 seconds, p99 about 10 seconds; I did not reach p99 under 2 seconds, and the tail is in the windowing stage." |
| 0:40 | UI queue, open a case (assisted view: graph, evidence table) | "An alert opens a case. The graph is the account's neighbourhood as of the alert time, so nothing from the future leaks in." |
| 1:05 | Click the transaction chips in the draft | "The draft cites transaction IDs. A validator rejects any ID or amount that is not in the evidence: Sonnet's raw drafts had 3 percent ungrounded citations, and after the validator zero. The pattern label stays a low-confidence suggestion." |
| 1:30 | Decide a case, then the Audit tab | "The analyst decides, and the decision is audited. Each bank only sees its own cases: row-level security, 20 of 20 negative controls caught." |
| 1:45 | Terminal: `make retrain AS_OF=... DRY=1` output, then the gate verdict and the MLflow alias | "Retraining is run by hand: a challenger is trained, a promotion gate checks it is not worse beyond tolerance, and a second person approves. There is no nightly Airflow schedule; I cut it, and the gate is honest that seed noise is larger than its tolerance." |
| 2:05 | Terminal: `ops.fault_injection` run and the reconcile summary | "Twenty fault runs killing the Flink task manager, the scorer, the alert service and the connectors: zero lost alerts, zero extra." |
| 2:30 | **TBD:** `connectors/banks/bank_c.yaml` and `make onboard-check` (timed Bank C onboarding) | "A third bank onboarded by configuration in TBD minutes with TBD code changes." Film after `results/M10/onboarding.json` exists. |
| 2:40 | **TBD:** the triage study table from `docs/results.md` | "Descriptive only: n of TBD reviewers; median time per case baseline vs assisted. It cannot show an effect." Film after `results/M10/triage_summary.json` exists. |
| 2:50 | The README results table | "Features are bit-identical across Spark and Flink; on the held-out test split, at the rules' alert volume the model caught 6.4 times the laundering with 97 percent fewer false positives. The limitations are in the README too." |

**Shots to prepare:** `make demo` (or the saved run) for the UI; one saved terminal capture for the fault
runs (`results/M08/summary.json`); the dashboard screenshot above.
**Do not say:** "accuracy", "beats the published GNN", "scales to X on AWS", "nightly retraining".
