# V2 Evaluation Plan and Roadmap — `stream-aml`

Planning date: 2026-12-11. **Targets are not achievements. Nothing below has been run.** No implementation before the cross-project review.

Units: effort is in **focused hours** of the owner's own time. Calendar estimates assume 25 focused hours a week. Spend is in US dollars at list prices; API costs are projections to be re-priced before any run.

---

## 1. Evaluation rules

1. **Freeze before build.** Each experiment below gets a short pre-registration file (`planning/v2/prereg/<id>.md`): hypothesis, metric with numerator and denominator, data, comparison arms, sample size, analysis, decision rule. It is committed before the first run and never edited afterwards; changes are appended with a date and a reason.
2. **One read of anything held out.** The V1 test-access gate and log are reused. A held-out set is read once per frozen model or system.
3. **Report every pre-registered result,** including failures and inconclusive ones. Post-hoc analyses are labelled as such.
4. **No V1 test split supports a new "blind" claim.** New evidence uses data V1 never touched (table below).
5. **Equal-budget comparisons.** Arms are compared at the same sample, the same visibility and the same resource budget.
6. **Regression limits** (§4) are checked after every milestone that touches the stream, the connectors or the database.

### Held-out data for V2

| Data | Status in V1 | Use in V2 |
|---|---|---|
| HI-Small, HI-Medium, HI-Large test splits | Read more than once | Regression only |
| **LI-Small, LI-Medium** (on the SSD; never referenced by the repo) | Untouched | Blind detection evaluation of frozen T (S5). Split boundaries are computed from timestamps only; labels are read once |
| LI-Large | Untouched | Deferred (needs paid Glue) |
| HI-Medium alerted cases outside the M06 samples | Never drafted, never used for prompt tuning | Investigation experiments (cluster C). Validation period for development, test period read once |
| Blind bank formats | Do not exist yet | Authored by independent people or taken from public standards (cluster A) |
| Mutation operators | Do not exist yet | Half are written before any check is built; the other half are written by someone else after the checks are frozen |

---

## 2. Metrics

Each row: V1 baseline or how it will be measured · exact definition · workload · comparisons · sample size and why · analysis · acceptance / failure · target / stretch · cost · confounders.

### Cluster A — semantic data contracts and blind onboarding

| ID | Metric | Definition | V1 baseline | Workload and arms | *n* and rationale | Analysis | Accept / fail | Target / stretch | Cost | Confounders |
|---|---|---|---|---|---|---|---|---|---|---|
| A1 | Mapping-fault detection rate | flagged mutants ÷ mutants that change ≥ 1% of canonical records | To measure with V1 `onboard-check` on the same suite. Known datum: the one observed silent fault was not caught (0 of 1) | Correct mappings for A, B, C and each blind format × fault operators × fields. Arms: V1 structural check; + generic range rules; V2 `contract-check` | ≥ 200 scored mutants: at 90% the Wilson half-width is about ±4.5 points | Rate by fault class with Wilson 95% intervals; held-out operators reported separately | Accept if ≥ 90% on classes declared detectable in the pre-registration **and** A2 holds. Fail if held-out operators score > 15 points below in-house ones | 95% / 98% | $0 | Operators written by the author of the checks; mitigated by the held-out half |
| A2 | False-alarm rate | correct mappings flagged `fail` ÷ correct-mapping trials | Not applicable | Each correct mapping × 20 resampled 1,000-row samples | ≥ 120 trials: 0 alarms gives a 95% upper bound of 2.5% | One-sided exact bound; family-wise control across checks | Accept if upper bound ≤ 5% | ≤ 2.5% | $0 | Resamples from one day are correlated; use different days |
| A3 | Silent-error escape rate on blind formats | fields still wrong after proposer + checks, before human review ÷ (15 fields × blind formats) | Bank C: 4 of 15 fields (27%) on one non-blind format; Bank B: 0 of 15 | Blind formats only. Arms: V1 assistant; human alone with `contract-check`; proposer v2 + `contract-check` | ≥ 5 formats (75 fields). Small; reported as counts | Counts by field and class; every escape written up | Accept if ≤ 2 escaped fields in total, each explained. No inferential claim | 0 | ≈ $5 | "Blind" depends on author independence; disclose who wrote what |
| A4 | Engine expressiveness | blind formats onboarded with 0 code changes ÷ blind formats; plus a list of every operation added | Bank C: 0 code changes, non-blind | Same formats | Same | Count and list | No pass/fail; report the count as it is | — | $0 | Standards-based formats will need code; that is expected |
| A5 | Time to onboard, solo and timed | minutes from receiving sample and brief to: checks green, approved, one replayed day clean | **Not measured** | Owner on ≥ 3 blind formats; ≥ 3 independent integrators on one format each from the runbook | 3–6 runs | Median and range only | Report; no target is claimed as met without the runs | Hypothesis: median ≤ 60 min for a CSV/JSON format | $0 | Learning effect across runs; record order |
| A6 | Proposer calibration | Brier score of per-field confidence; error rate among fields not marked `needs_human` | V1 assistant gives no confidence | Blind formats + mutation-derived cases | All fields | Reliability plot; selective risk at stated coverage | Accept if every wrong field was either flagged by a check or marked `needs_human` | — | incl. | Few fields; descriptive |

### Cluster B — event-time latency, completeness, accounting

| ID | Metric | Definition | V1 baseline | Workload and arms | *n* and rationale | Analysis | Accept / fail | Target / stretch | Cost | Confounders |
|---|---|---|---|---|---|---|---|---|---|---|
| B1 | Latency-model fit | R² between predicted watermark wait and measured connector→features latency, per record | Percentile match only: predicted p99 8,512 ms vs measured 8,571–9,530 ms (`planning/v2/evidence/`) | Cold cell re-run with per-record stage timestamps; `B` ∈ {0, 60, 120 s}; pacing by rate and by speed-up | ≥ 10⁵ records per configuration | R², residual plot, prediction written down before each run | Accept if R² ≥ 0.9 in ≥ 3 configurations. Fail (hypothesis rejected) if < 0.7 | — | $0 | Minute-resolution ties; cross-partition skew |
| B2 | Ingest→scored latency at real-time speed | p50 / p95 / p99 of `ts.scored − ts.replay` over all records at `v` = 1 | Not measured. Model predicts ≥ 120–180 s for V1's configuration | 1–2 h real-time replay with sub-minute deterministic jitter; V1 config vs V2 config (bound from measured lateness, short connector linger, 1 s checkpoints) | ≥ 2 × 10⁴ records per arm | Bootstrap intervals on p99; also `v` ∈ {10, 60} to confirm the 1/`v` scaling | Accept if the V2 arm meets the service level stated in the pre-registration (set after discovery interviews; default hypothesis p99 ≤ 10 s) with late rate within budget (B3) | p99 ≤ 5 s | $0 | One laptop; jitter is synthetic |
| B3 | Completeness vs bound | late legs ÷ legs, as a function of `B` under injected disorder | 0 late in V1 (no disorder injected) | Disorder injector: exponential delays with mean ∈ {0, 1, 5, 30 s} and a heavy-tailed variant; `B` ∈ {0, 5, 30, 120 s} | ≥ 10⁶ legs per cell | Exact binomial intervals; curve of late rate and latency vs `B`; alerts changed vs the no-disorder reference | Choose the smallest `B` with late rate ≤ 10⁻⁴ at the disorder level the pre-registration names as the design point | — | $0 | Disorder model is invented; state it |
| B4 | Record accounting residual | `canonical_in − (scored + late + dedup_dropped + held_at_end)`, per run and partition | Unaccounted in V1: 398 of 945,000 (EKS step); D58's 311,528 in one run | 20 fault runs (exactly-once) + 20 at-least-once kill runs with per-partition offsets recorded and topics kept | 20 + 20 | Exact equality; any non-zero residual is investigated to cause | Accept if residual = 0 in 40 of 40, **or** every non-zero residual has an identified cause. D58 is closed when a shortfall is reproduced and located, or bounded at 0 of 20 with the harness shown able to detect a missing partition (inject one) | — | $0 | The original D58 run cannot be re-inspected |
| B5 | End-to-end sustained throughput | highest offered rate with bounded lag in every stage for ≥ 15 min, open-loop | Flink stage only: ~4,000 msg/s local; 5,921 msg/s for 90 s on EKS | Local ladder with lag sampled at every consumer group; scorer with 1 and N consumers | 5 rungs × 15 min | Lag slope per stage with intervals; report the limiting stage | No target. Report the number and the bottleneck | — | $0 (optional EKS confirmation ≈ $5–10) | Generator ceiling near 3,400–3,500 msg/s on the laptop (D59): the generator must be shown not to be the limit |
| B6 | Exactly-once under long outage | lost or duplicated outputs when the job is down longer than the sink's transaction timeout | **Never tested** | Stop the job for > 600 s mid-run, restore | 3 runs | Reconcile against baseline | Report. A loss is a finding to document and mitigate (timeout setting, alert), not to hide | — | $0 | — |

### Cluster C — budgeted evidence investigation

| ID | Metric | Definition | V1 baseline | Workload and arms | *n* and rationale | Analysis | Accept / fail | Target / stretch | Cost | Confounders |
|---|---|---|---|---|---|---|---|---|---|---|
| C1 | Subgraph recovery F1 (primary) | transaction-level F1 of returned evidence against the true pattern instance, at a fixed edges-read budget, as-of alert | V1 builder on validation: 2,418 of 4,210 knowable pattern transactions shown (recall 57.4%); precision not measured | New HI-Medium cases. Arms 0–3 (master plan §8.3). Budgets: 150 and 500 edges read | Deterministic arms: ≥ 30 cases per type (≥ 240) + ≥ 100 false positives. Agent arm: the stratified subset the spend cap buys (plan: 160 cases × 2 repeats) | Paired bootstrap over cases for arm differences; repeats averaged within case | Arm 1 accepted as the V2 design if recall on knowable transactions ≥ 0.80 at 500 edges. Agent adopted only under the rule in master plan §8.13 | Recall ≥ 0.90 | $0 for arms 0–1; ≤ $60 cap for arms 2–3 | Generator templates favour arm 1; the agent comparison is powered only for differences ≥ ~0.07 |
| C2 | Recovery as-of review | Same, evidence as of alert + 24 h and + 72 h | 41.6% of pattern transactions occur after the alert | Same cases | Same | Reported as a separate condition, never pooled with C1 | Descriptive | — | incl. | Must not be presented as alert-time performance |
| C3 | Typology accuracy | correct type ÷ laundering cases whose recovered subgraph contains the type-defining edges | Sonnet 27 of 55 well-covered (49.1%); constant guess 27.3% | Arms 1–3 | ≥ 30 per type | Per-type and pooled with Wilson intervals; McNemar between arms; macro reported only with per-type *n* | Arm 1 must beat the constant guess by ≥ 20 points pooled | ≥ 80% pooled | incl. | Label is instance-level; alert-time evidence may make some cases undecidable — count them |
| C4 | False-pattern rate on false positives | false-positive alerts given a typology ÷ false-positive alerts | Sonnet 16 of 50 (32%) | Arms 1–3 | ≥ 100 | Wilson interval | Accept if upper bound < 15% | ≤ 5% | incl. | False positives near real patterns are hard by construction |
| C5 | Claim validity | (a) verifier agreement with hand labels on a claim sample; (b) narrative sentences with no supporting verified claim, by human audit | V1 validator checks existence only; no audit | 100 claims and 100 sentences sampled | 100 each | Proportions with intervals | (a) ≥ 98% agreement; (b) ≤ 2% | — | 3–4 h of auditing | Auditor is the owner; have a second person label 30 |
| C6 | Enforced properties | cross-tenant or future rows returned by any tool ÷ generated adversarial tool calls | V1 evidence query has no tenant filter | Property-based generator: random tenant, account, window and as-of combinations, including requests the model was induced to make | ≥ 10⁴ generated calls | Must be exactly 0 | Any non-zero is a defect, not a rate | 0 | $0 | Tests only what the generator explores |
| C7 | Cost and time per case | dollars, tokens, tool calls, seconds; and per *recovered* case | V1: Sonnet $12.42 per 1,000 single-call cases (batch) | All arms | All runs | Distributions | Report | — | incl. | Batch vs online pricing |

### Supporting

| ID | Metric | V1 baseline | Plan | Accept |
|---|---|---|---|---|
| S1 | API-level negative controls caught by their own check | None exist; any header is accepted | ≥ 8 controls (missing token, expired, wrong audience, wrong issuer, forged tenant claim, role escalation, tampered signature, reused token after logout if implemented) | 8 of 8; RLS suite stays 32 of 32 |
| S3a | Gate false-reject rate on no-change retrains | 1 of 1 no-change control rejected (D73) | 20 no-change trials (different seeds) | ≥ 18 of 20 pass |
| S3b | Gate power on a degraded model (1% of rows) | Rejected by V1 gate (2 of 2), uninformative given S3a | 20 trials | ≥ 18 of 20 rejected |
| S5a | Leakage-free matched-volume comparison | Test-matched: 8,389 TP / 190 FP vs rules 1,184 / 7,395 | Threshold chosen on HI-Large validation to match the rules' validation alert rate; applied once to test; logged | Report whatever it shows; replaces the test-matched headline |
| S5b | Frozen T on LI-Small and LI-Medium | Not measured. Published for context: XGBoost on graph features 27.30 / 28.16; best GNN variant in the same table 33.07 / 36.07 (minority-class F1 %, Egressy et al. 2024, tail-inclusive protocol) | One read per dataset; F1 at frozen thresholds, PR-AUC, rules baseline; both tail conventions; day-block bootstrap | Report whatever it shows. Expected to be much lower than HI results |
| S2 | Detection under private visibility | Not measured (all V1 numbers are pooled) | Offline: features from tenant-visible legs only, same model recipe, validation only | Report the difference |

---

## 3. Experiments and decision rules (summary)

| Exp | Question | Decision it drives |
|---|---|---|
| E-A1 | Do semantic checks catch silent mapping faults that structural checks miss? (A1, A2) | Whether `contract-check` gates onboarding |
| E-A2 | On formats the author did not design, how many fields end up silently wrong, and how many need code? (A3, A4) | The FDE claim's wording |
| E-A3 | How long does a solo onboarding take? (A5) | Whether a minutes figure may be quoted |
| E-A4 | Does propose–verify–select beat whole-file LLM proposal and a human with checks? (A3, A6) | Which proposer ships |
| E-B1 | Does the watermark model predict per-record latency? (B1) | Whether the root cause is closed |
| E-B2 | What latency and late rate does each bound give under disorder? (B2, B3) | The bound per source and the stated service level |
| E-B3 | Is every record accounted for, and where did D58's rows go? (B4, B6) | Whether "no loss" may be claimed and at what scope |
| E-B4 | What limits end-to-end throughput? (B5) | Any throughput claim |
| E-C1 | At equal budget, which arm recovers the most of the true subgraph? (C1, C2) | Deterministic vs agent |
| E-C2 | Does better evidence fix typology and false-pattern rates? (C3, C4) | Whether a typology label is shown at all |
| E-C3 | Do the enforced properties hold under generated adversarial calls? (C6) | Whether tools may be enabled |
| E-S3 | Does the new gate pass no-change and reject degraded? | Whether "gated promotion" may be claimed |
| E-S5 | How does frozen T do on untouched LI data and at a validation-chosen matched volume? | The detection headline |

---

## 4. Regression limits for what V1 does well

Checked with V1's own scripts on unmodified inputs (raw timestamps, default bound, two-bank replay):

| Capability | Limit |
|---|---|
| Spark ↔ Flink parity, HI-Small | 5,078,345 of 5,078,345 rows equal; 0 missing, extra, duplicate |
| Exactly-once restarts | 5 of 5 |
| Fault runs against the golden run | 20 of 20; lost, extra, duplicate cases and score mismatches all 0 |
| Row-level security | 32 of 32 checks, 20 of 20 negative controls |
| Served scores | Byte-identical v3 scores on a fixed 100,000-row slice |
| Leakage tests, unit tests, `make results` | Green; `make results` idempotent |
| V1 result files | Never overwritten; V2 writes under `results/V2/` |

A change that breaks a limit is reverted or the limit's change is justified in the decision log before merging.

---

## 5. End-to-end cost and performance

Reported once, at the end, for the whole V2 path rather than per component:
- One replayed day at real-time-equivalent settings: latency distribution, late rate, accounting residual.
- One blind onboarding from sample to live: minutes, checks run, human decisions required.
- Investigation over the day's alerts: cases processed, dollars, seconds per case, share needing review.
- Total V2 spend against the budget in §7.

---

## 6. Roadmap

### Dependencies

```mermaid
flowchart LR
  M0["M0 Freeze and truth-up"] --> M1["M1 Identity and visibility"]
  M0 --> M2["M2 Latency model and accounting"]
  M0 --> M3["M3 Contract checks and mutation harness"]
  M0 --> M5["M5 External validation (runs in parallel)"]
  M3 --> M4["M4 Blind formats, proposer v2, approvals, timed runs"]
  M5 --> M4
  M1 --> M6["M6 Investigation core (deterministic)"]
  M6 --> M7["M7 Agent arm and trajectory evals (conditional)"]
  M0 --> M8["M8 Supporting: gate, LI evaluation, CI"]
  M2 & M4 --> M9["M9 Package"]
  M6 -.-> M9
  M5 -. "latency requirement" .-> M2
```

### Milestones

**M0 — Freeze and truth-up** · essential · 10–14 h · $0
- *Components:* git tag `v1.0`; push `main`; new `docs/errata_v1.md` (latency root cause, tail-convention note, scope notes); new `eval/v2_matched_volume_val.py`; `planning/v2/prereg/`.
- *Tasks:* correct resume wording (FDE doc §5); run S5a once; write and commit all pre-registrations; compute LI split boundaries from timestamps only.
- *Tests:* access-log line written; `make results` idempotent.
- *Acceptance:* errata committed; S5a JSON exists with its log line; three resumes updated.
- *Learning:* re-derive every number on your resume from its JSON by hand, without the rendered table.
- *Risk:* the leakage-free number is less striking. Use it anyway.
- *Stop:* none; this is unconditional.

**M1 — Identity and visibility baseline** · essential · 18–26 h · $0
- *Components:* `services/api/app.py`, new `services/api/auth.py`, compose (an OIDC provider), `web/src/session.tsx`, additive column for token id in the audit table, `tests/integration/test_api_auth.py`, visibility filter in the evidence query behind a flag, a one-page data-sharing policy.
- *Tests:* S1 controls; RLS suite; property test on the evidence filter.
- *Acceptance:* S1 8 of 8; RLS 32 of 32; no evidence row outside policy in 10⁴ generated cases.
- *Learning:* OAuth2 and OIDC flows; JWT validation pitfalls; what RLS does and does not protect.
- *Risk:* the UI login flow consumes time. Keep it to the authorization-code flow against the local provider.
- *Stop:* if the provider integration exceeds 10 h, switch to locally signed tokens with a documented key and move on.

**M2 — Latency model and record accounting** · essential (confirmation half 30–40 h); policy half 15–20 h is portfolio-ready · $0
- *Components:* stage-timestamp headers in connector, Flink sink serializer, scorer; replayer pacing, jitter and disorder options; connector linger flag; `eval/v2_latency_model.py`; `ops/accounting.py`; per-partition counts in the reading harness. Flink operator logic is not changed.
- *Tasks:* E-B1; connector linger; E-B3 including 20 at-least-once kill runs with topics kept and an injected missing-partition control; then (policy half) lateness monitor, E-B2 sweeps, B6 outage test, a written service-level statement.
- *Acceptance:* B1 and B4 as specified; a prediction log written before each run.
- *Learning:* see §8, cluster B.
- *Risk:* per-record fit is worse than the percentile fit because of cross-partition skew. That is a finding; extend the model with the skew term.
- *Stop:* R² < 0.7 after instrumentation → stop policy work and investigate the residual first.

**M3 — Contract checks and mutation harness** · essential · 45–60 h · $0–2
- *Components:* new `stream/connectors/contract_check.py` and `contract/` package (K2–K5), `tests/contract/`, `tools/mutate_mapping.py`, calibration of bands on A↔B↔C.
- *Tasks:* write half the mutation operators first; implement K2 and K4 by hand; K3, K5; calibrate; E-A1 on in-house operators.
- *Acceptance:* A1 ≥ 90% on declared-detectable classes; A2 bound ≤ 5%; the V1 Bank C proposal fails and the real `bank_c.yaml` passes (the acceptance test D104 asked for).
- *Risk:* checks overfit to the three known banks. The held-out operators and blind formats in M4 test that.
- *Stop:* if A2 cannot be brought under 5% without gutting A1, ship warnings with waivers instead of hard failures and say so.

**M4 — Blind formats, proposer v2, approvals, timed onboarding** · essential for the FDE claim · minimum 40–50 h, full 55–75 h · ≈ $5
- *Components:* renderers for 2–3 standards-based formats (written by someone other than the engine's author where possible); engine operations as needed (each logged as a code change); `tools/propose_mapping.py` v2; `bank_mappings` table and approval flow using the existing approvals table; connector hash check; `docs/onboarding.md` v2 as the runbook.
- *Tasks:* collect ≥ 3 independently authored formats (M5); freeze checks; held-out mutation operators from a second person; E-A2, E-A3, E-A4.
- *Acceptance:* A3–A6 reported; approval invariant tested (a connector refuses an unapproved hash).
- *Risk:* fewer than three independent authors. Fallback: standards-based formats only, and the claim says "public message formats", not "blind customer formats".
- *Stop:* three weeks without three authors → fallback.

**M5 — External validation** · essential for FDE evidence · 20–45 h of your time over 3–6 calendar weeks · $0–150
- Defined in `FDE_VALIDATION_AND_RESUME.md`. Starts at M0 because recruitment has lead time. No outreach before the cross-project review.
- *Acceptance:* ≥ 5 practitioner interviews synthesised into requirements; ≥ 3 independent integrator sessions; acceptance results recorded.
- *Stop:* see the fallback in that document.

**M6 — Investigation core (deterministic)** · portfolio-ready · 70–90 h · $0
- *Components:* new `services/investigation/` (tools, visibility-bound queries, event log, deterministic investigator, claim verifier), `contracts/` additions, `eval/v2_investigation_*.py`, case sampling from HI-Medium.
- *Tasks:* freeze the task and samples; hand-write the verifier and one motif search; arms 0 and 1; E-C1 (deterministic arms), E-C3, C5a.
- *Acceptance:* C1 rule for arm 1; C6 exactly 0.
- *Risk:* HI-Medium case tables do not exist yet (V1's case database is HI-Small). Building them is part of the estimate.
- *Stop:* if arm 1's recall on knowable transactions is below 0.65 at 500 edges after two heuristic iterations on validation, pause and reconsider the task definition before spending on LLM arms.

**M7 — Agent arm and trajectory evaluation** · portfolio-ready, conditional on allocation · 45–60 h · ≤ $60
- *Components:* a raw tool-calling loop (no framework), arms 2 and 3, trajectory logging and a failure-class labelling sheet, optional thin MCP wrapper over the tool API.
- *Tasks:* price the run before spending; E-C1 for LLM arms; E-C2; C5b; C7.
- *Acceptance:* the pre-registered decision rule applied and written up either way.
- *Stop:* projected spend above the cap, or arm 1 already at ≥ 0.90 recall with C4 met → skip the agent arm and record why.

**M8 — Supporting fixes** · portfolio-ready · S3 20–28 h, S5b 12–18 h, S6 8–12 h, S2 ablation 10–14 h · $0
- *Acceptance:* S3a, S3b; S5b reported; CI jobs green with a seeded failing case.

**M9 — Package** · essential · 8–20 h · $0
- Regenerate results under `results/V2/`; update README headline rows; write `docs/v2_report.md` with negative results; update the three resumes from measured numbers only.

**Stretch (off the critical path):** X1 speculative emission with provisional alerts (40–60 h) · X2 graph-feature reproduction under V1's protocol (30–40 h) · X3 LI-Large on Glue (≈ 10 h, $40–50) · X4 analyst triage study, only with real practitioners.

### Scopes

| Scope | Milestones | Hours | Calendar at 25 h/week |
|---|---|---|---|
| **Immediate** | M0 | 10–14 | Week 1 |
| **Minimum coherent V2** | M0, M1, M2 (confirmation), M3, M4 (minimum), M5 (minimum), M9 (light) | 170–230 | 7–9 weeks |
| **Portfolio-ready** | + M2 (policy), M4 (full), M6, M7, M8 | + 195–275 | 15–20 weeks in total |
| **Stretch** | X1–X4 | + 80–150 | — |

These are long because the plan assumes you write the core of each cluster yourself. If Claude Code writes everything again, the hours fall by half or more and the project repeats V1's main weakness.

**Priority by benefit per hour:** M0 → M2 confirmation → M1 → M3 → M5 → M4 → M6 → M8 (S3, S5b) → M7 → stretch.

---

## 7. Budget

| | Low | Realistic |
|---|---|---|
| Cloud | $0 (everything local) | $0–10 (one optional EKS confirmation of B5) |
| LLM API | ≈ $5 (proposer runs; agent arm skipped or on 40 cases) | ≈ $50–65 (proposer + agent arm at the cap) |
| Participants | $0 (volunteers) | $100–150 (small thank-you gift cards for 8–10 people) |
| **Total** | **≈ $5** | **≈ $160–225** |

The realistic column buys the agent comparison and makes recruitment easier. Neither is needed for the minimum scope.

---

## 8. Disposition of every material V1 issue

| V1 issue | Disposition | Where |
|---|---|---|
| V1-01 latency claim | Address | M0 wording; M2 |
| V1-02 no authentication | Address | M1 |
| V1-03 pooled graph | Address (policy + evidence scope); ablation is portfolio-ready | M1, M8 |
| V1-04 headline comparison | Address | M0 (S5a), M8 (S5b) |
| V1-05 "agent" and validator | Address or rename | M0 wording; M6, M7 |
| V1-06 onboarding independence | Address | M3, M4, M5 |
| V1-07 promotion gate | Address | M8 |
| V1-08 drift monitor | **Accept and re-scope**: stop claiming it as a capability; replace with continuously run contract invariants if time allows (S4, stretch) | M0 wording |
| V1-09 record accounting | Address | M2 |
| V1-10 end-to-end throughput | Address locally; EKS confirmation optional | M2 |
| V1-11 maker-checker | Address (first real use: mapping approval) | M0 wording; M4 |
| V1-12 published baselines | Address in errata; reproduction deferred | M0; X2 |
| V1-13 ownership | Address | §9 below, every milestone |
| V1-14 injection claim | Re-scope now; real controls only if tools ship | M0; M6 |
| V1-15 holdout reuse | Address with new data | §1 |
| V1-16 CI | Address lightly | M8 |
| V1-17 cross-platform training | **Accept**; documented in V1 | — |
| V1-18 no practitioner evidence | Address | M5 |
| V1-19 connector micro-batch | Address | M2 |
| V1-20 unpushed commits | Address | M0 |

---

## 9. Personal mastery plan

Rule for V2: for each flagship cluster, the named core is written by you, in an editor with AI assistance turned off, and committed without a co-author trailer. Claude Code may write scaffolding, tests you specified, harness code and documentation. After each milestone, explain the core aloud to someone, or record yourself, with no notes.

### Cluster A

- **Prerequisites:** schema matching and why it is hard; data contracts; exact decimal arithmetic; binomial and two-sample tests; multiple comparisons; property-based and mutation testing; Postgres constraints.
- **Write without AI:** (1) the reconciliation check, with JPY and BTC edge cases; (2) the account fingerprint and overlap check, including the calibrated band; (3) eight mutation operators over the mapping's parsed form; (4) on paper, map one public payment message to the canonical schema before touching any tool; (5) compute the overlap test's power for *n* = 1,000 by hand.
- **Decisions you own:** which checks hard-fail; the false-alarm budget; what "blind" means and how it is disclosed; the approval rule.
- **Reproduce a failure:** rerun V1's Bank C proposal and show which check catches it; construct a double fault that cancels in reconciliation and show which family still sees it.
- **Interpret:** why a false alarm costs more adoption than a miss in onboarding; why three timed runs are an observation, not a benchmark.
- **Interview questions and the reasoning expected:**
  - *"A customer's file loads with zero errors and the downstream numbers look wrong. What do you do?"* → Parse coverage is not correctness; check invariants that relate fields (reconciliation), relate this source to others (referential overlap), and relate distributions to known tenants; look at five raw rows next to their canonical form; bisect the mapping.
  - *"How do you validate a mapping with no ground truth?"* → Invariants, metamorphic relations, cross-source consistency, a shadow run, and explicit human attestation for fields no check can verify.
  - *"Where would you let an LLM act in this workflow?"* → Generating candidates and value maps; never as the verifier; it must abstain where nothing verifies its output.
  - *"Your assistant was confidently wrong. Why, and what changed?"* → The check it optimised measured the wrong thing; identity needs evidence from outside the file.

### Cluster B

- **Prerequisites:** event time and processing time; watermarks and triggers; Flink keyed state and timers; checkpoints and the two-phase-commit sink; Kafka transactions, `read_committed` and the last stable offset; consumer groups; basic queueing; open-loop load generation and coordinated omission.
- **Write without AI:** (1) a toy event-time sorter with a bounded-out-of-orderness watermark and tests for late events; (2) the latency model, with predictions recorded before each run; (3) the per-partition accounting check; (4) a thirty-line transactional producer and `read_committed` consumer that shows records appearing at commit; (5) the murmur2 partition of three keys by hand.
- **Decisions you own:** the bound per source; the late-rate budget; the service-level statement; whether the speculative path is worth building.
- **Reproduce failures:** stall the watermark by silencing a bank; lose legs by turning idleness on; an outage longer than the transaction timeout.
- **Interpret:** why a 2.2 s median was true and misleading; why zero `pendingRecords` does not mean the pipeline keeps up; what a sawtooth in committed lag says.
- **Interview questions:**
  - *"Why is your p99 ten seconds?"* → It is the watermark wait: bound plus timestamp granularity, divided by event-time speed. In replay the dense opening stretches it; at real time it is minutes. Then the trade against late data.
  - *"What does exactly-once mean in your system, and where does it stop?"* → Flink state, source offsets and a transactional sink commit together; the scorer is at-least-once; alerts are idempotent on the transaction id; a transaction that outlives its timeout is the hole.
  - *"How would you get sub-second alerts?"* → Shrink the bound to measured lateness, or emit provisionally on arrival and confirm at the watermark; say what each costs.
  - *"How do you choose a watermark bound?"* → From the measured lateness distribution and a stated loss budget, per source, monitored.

### Cluster C

- **Prerequisites:** best-first search; time-respecting paths; bounded cycle enumeration; tool-calling mechanics and structured outputs; loop termination and budgets; paired statistics; threat modelling (assets, boundaries, enforced versus observed properties).
- **Write without AI:** (1) the claim verifier for four claim types with negative tests; (2) budgeted best-first expansion; (3) a raw tool-calling loop under 150 lines with malformed-output handling and a hard budget; (4) a property test for the tenant filter; (5) failure labels for twenty trajectories.
- **Decisions you own:** the tool set and each bound; stop rules; the adoption rule; what the model can never do.
- **Reproduce failures:** hub explosion; a repeated-call loop; an injected instruction that asks for another tenant's data and is blocked by the query layer, shown in the log.
- **Interpret:** why arms are compared at equal budget; why a macro average over tiny classes misled V1; cost per recovered case.
- **Interview questions:**
  - *"When would you not use an agent?"* → When a deterministic procedure reaches the same result at lower cost and variance; here is the experiment and its result.
  - *"How do you evaluate an agent beyond final accuracy?"* → Trajectory: tool-call validity, budget use, redundant calls, failure classes; repeats for variance; paired comparison at equal budget.
  - *"How do you stop prompt injection from doing damage?"* → Remove capability rather than hoping for compliance: read-only tools, tenant and time bound server-side, no write path, human disposition. Then measure compliance separately and call it what it is.
  - *"How is your investigation resumable?"* → Append-only event log, pure tools, replay.

---

## 10. Risks and stopping criteria

| Risk | Signal | Response |
|---|---|---|
| Scope sprawl into three half-finished flagships | M3 not accepted by week 6 of the minimum scope | Drop cluster C from this cycle; finish A and B |
| Recruitment fails | < 5 practitioners after 4 weeks; < 3 independent authors after 3 weeks | Fallbacks in the FDE document; reduce the claim |
| Hand-writing slows everything | A core takes > 2× its estimate | Shrink the core (fewer claim types, fewer checks), not the rule |
| Agent comparison is underpowered | Interval on the arm difference spans ±0.05 | Report as inconclusive; do not add cases until re-priced |
| A result contradicts a current resume line | Any | The resume changes, not the result |
| Job search timing | An offer process needs the project now | M0 alone already makes the current resume defensible; ship that and continue |
