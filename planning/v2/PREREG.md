# Pre-registration (skeleton) — stream-aml V2

**Status: skeleton. Nothing below is frozen.** Created in P2-B00. A section is filled by the owner, in the batch that
runs the experiment, **before the first run** of that experiment; then the file's hash is recorded in
[`LEDGER.md`](LEDGER.md) and the section is not edited again. Prediction, thresholds and decision rule are never
changed after seeing a result. A negative or inconclusive result is recorded in the same place as a positive one.

Fields marked "from the planbook" are copied from `PROJECT_2_V2_IMPLEMENTATION_PLANBOOK.md` and the scorecard in
`05_COMBINED_ROADMAP_AND_SUCCESS_SCORECARDS.md` (as read on 2026-12-11) so the owner confirms them, not so they are
final. Every other field is empty on purpose: a hypothesis or a prediction typed here by a tool would not be a
prediction.

## Freeze record

| Item | Value |
|---|---|
| Frozen on | (date) |
| SHA-256 of this file at freeze | (fill) |
| Git SHA of the repository at freeze | (fill) |
| Frozen by | (owner) |
| Sections frozen | (list ids) |

## Template for every section

```
### <id> <title>
- Batch / gate:
- Question (one sentence):
- Hypothesis:
- Prediction, written before any run (numbers, with how they were computed):
- Design (configurations, seeds, order of runs, what is held fixed):
- Data and split used; what is held out and who has not seen it:
- Metric(s) and how each is computed:
- Sample size per cell, and the denominator:
- Decision rule / threshold (copied from the planbook, then the owner's):
- What counts as a failure of the experiment itself (not of the hypothesis):
- Stopping rule and cut rule:
- Analysis to run, and the analysis NOT to run (no post-hoc subgroup that is not listed here):
- Where results are written (results/V2/<batch>/…) and which script writes them:
- Status: not started / registered / run / reported
```

---

## B00 — Detection re-score

### P2-E-R0 Validation-matched re-score of the tuned model
- Batch / gate: P2-B00 · decision at the owner's discretion (optional run)
- Question: What do the tuned model's TP and FP look like when its threshold is chosen on validation to match the rules' validation alert rate and applied once to test?
- Hypothesis:
- Prediction:
- Design: `tools/rescore_validation_threshold.py`; selection rule as written in the script (`SELECTION_RULE`); one read of the test split.
- Data and split used:
- Metric(s): threshold, alert rate, TP, FP (all-test and tail-free)
- Decision rule: none; reported next to the frozen-threshold figures
- Where results are written: `results/V2/b00/rescore.json`
- Status: script and synthetic tests written; **not run** (owner-only: needs `data/`)

## B01 — Latency model and record accounting

### P2-E-B1 The watermark model predicts per-record latency
- Batch / gate: P2-B01 · gate J1 (from the planbook)
- Question: Does a per-record watermark-wait model, with a skew term, predict the measured ingest-to-score latency?
- Hypothesis:
- Prediction (written before each run; per configuration):
- Design: cold cell with stage timestamps; out-of-orderness bound B ∈ {0, 60, 120 s}; pacing by rate and by speed-up; at least 4 configurations × 2 runs (from the planbook)
- Metric(s): R², mean absolute error, 95th percentile of absolute error, signed bias, each with the number of records
- Sample size: at least 10^5 records per configuration (from the planbook)
- Decision rule: R² ≥ 0.9 **and** median absolute error ≤ 15% of the predicted value in at least 3 configurations (from the planbook); R² alone is not accepted
- Where results are written:
- Status: not started

### P2-E-B3 Every record is accounted for
- Batch / gate: P2-B01 · release gate (from the planbook)
- Question: Does every record entering the pipeline end up scored, or is its absence located per partition?
- Hypothesis:
- Prediction:
- Design: 20 exactly-once fault runs and 20 at-least-once kill runs, topics kept; one injected missing partition (from the planbook)
- Metric(s): runs with residual zero or located ÷ 40
- Sample size: 40 runs; 0 failures gives an upper bound of 7.2% (from the planbook)
- Decision rule: 40 of 40 (from the planbook). A reproduced loss is a finding: located, reported, mitigated or documented
- Where results are written:
- Status: not started

## B02 — Identity and visibility

### P2-S1 Authentication negative controls
- Batch / gate: P2-B02 · gate J8 (from the planbook)
- Cases (from the architecture file): missing token; expired; not yet valid; wrong audience; wrong issuer; tampered signature; `alg: none`; HS256 signed with the public key; forged tenant claim; role escalation; self-approval; development headers in required mode
- Decision rule: at least 12 of 12 fail on their own check
- Status: not started

### P2-S2 Evidence rows outside the visibility policy
- Batch / gate: P2-B02 · gate J8
- Depends on: the signed visibility decision (`docs/decisions/visibility.md`)
- Metric: evidence rows outside policy, over generated (tenant, account, …) cases
- Decision rule: exactly 0 in at least 10,000 cases (from the planbook)
- Status: not started; blocked on the visibility decision

## B03 — Streaming depth

### P2-E-B2 Real-time latency
- Batch / gate: P2-B03 · exploratory
- Question: Does real-time latency match the prediction?
- Prediction (written first):
- Design: 1–2 h at speed 1; the V1 bound and one reduced bound; speeds 10 and 60 to confirm 1/v scaling
- Metric(s): p50, p95, p99 of `ts.scored − ts.replay`, with bootstrap intervals
- Sample size: at least 5×10^4 records per run
- Decision rule: none; reported against the prediction, no invented target
- Status: not started

### P2-E-B4 Disorder grid
- Batch / gate: P2-B03 · exploratory
- Design: bound B ∈ {5, 30, 120 s} × injected delay ∈ {none, exponential with mean 5 s, heavy-tailed with a 99th percentile near 120 s}; 9 cells; accelerated replay; deterministic seeds fixed before the first run. The distributions are invented and are labelled so.
- Prediction per cell (written first):
- Metric(s): completeness (on-time ÷ all), share to `tx.late`, latency percentiles
- Sample size: at least 10^5 records per cell
- Status: not started

### P2-E-B5 Throughput ladder
- Batch / gate: P2-B03 (local), P2-B04 (cloud) · exploratory
- Design: local ladder until lag grows without bound; cloud 3,000 / 6,000 / 10,000 msg/s with scorer replicas 1, 2, 4
- Metric: highest rate with bounded lag for 10 minutes; the limiting stage; end to end, not Flink-only
- Status: not started

### P2-E-B6 Outage longer than the transaction timeout
- Batch / gate: P2-B03 · reported
- Design: job stopped for more than 600 s mid-run; 3 local runs and 1 cloud run
- Metric: lost and duplicated outputs ÷ expected
- Status: not started

## B05 — Contract checks and mutation harness

### P2-E-A1 Detection of silent mapping faults
- Batch / gate: P2-B05 · gate J3 (from the planbook)
- Pre-registered before any run: fault classes declared detectable / detectable with consortium data / undetectable; thresholds; the in-house operator list. Hash pinned before the first run.
- Baseline: V1's `onboard-check`
- Metric(s): detection per class with Wilson intervals; in-house and held-out operators reported separately; false-alarm upper bound over at least 120 trials (each correct mapping × 20 resampled 1,000-row samples from different days)
- Decision rule: detection on declared-detectable classes at least 90% (lower bound at least 85%); false-alarm upper bound at most 5% (from the scorecard)
- Status: not started; the consortium classes depend on the visibility decision

### P2-E-A6 Downstream harm of undetected mapping faults
- Batch / gate: P2-B05
- Design: for each undetected mutant class, replay one day through features and scoring in scratch topics
- Metric(s): share of records with changed features; alerts gained and lost against the correct mapping
- Status: not started

## B06–B08 — Schema inference and independent onboarding

### P2-E-A4 Proposers compared
- Batch / gate: P2-B08 · decided at gate J6
- Arms: (to be listed by the owner before the run); each arm run once on the new formats
- Status: not started

### P2-E-A5 Calibration of proposer confidence
- Batch / gate: P2-B06 (development), P2-B08 (test)
- Status: not started

### P2-E-A2 Escaped wrong fields on formats not designed by the owner
- Batch / gate: P2-B08 · release criterion (from the planbook)
- Metric: escaped wrong fields in total, each explained
- Decision rule: at most 2 in total (from the scorecard)
- Status: not started

### P2-E-A3 Exact scoring against canonical truth
- Batch / gate: P2-B08
- Metric(s): per-format tables, scored exactly against canonical truth
- Status: not started

## Not pre-registered here

The release-gate regression limits (parity, restarts, fault runs, RLS) are existing V1 measurements that must still
pass; they have no hypothesis to register.
