# V1 Evidence Audit — Real-Time Money-Laundering Detection (`stream-aml`)

Audit date: 2026-12-11. Auditor: independent planning session (read-only on V1).
Repository: `~/code/stream-aml`, branch `main`, HEAD `18d78f3` (2026-12-06 18:56 -0500), 518 commits, clean tree, **12 commits ahead of `origin/main` (`2f899b3`)**.

Labels: **[Certain]** directly supported by a file or forced by logic · **[Likely]** strong inference · **[Unclear]** insufficient information · **[Guessing]** gap-filling.
Kinds of statement: *observation* (read from a file), *claim* (made by V1 docs or a resume), *hypothesis* (mine, testable), *proposal*, *target*.

---

## 0. Bottom line

1. **The engineering discipline in V1 is real and unusual.** Every headline number traces to a script-written JSON with a git SHA; negative results are kept; protocols were pre-registered. I re-derived the main figures from raw files and found no fabricated or mis-transcribed number. [Certain]
2. **Several resume claims go further than that evidence.** The most serious: the "2.2 s median ingest-to-alert latency" is an artifact of replaying at roughly 386× real time (§5.5); "maker-checker approval" is not used by the running system; "LLM agent" is one structured-output call; "tenant-level data isolation" does not cover features or evidence; "7× / 97%" uses a threshold matched on test rows against the project's own weak rules. [Certain]
3. **Two root causes V1 left open are now largely explained** by bounded, read-only analysis in this session:
   - The p99 latency tail is the event-time watermark wait. A zero-parameter model predicts p95/p99/max of 6,998 / 8,512 / 8,794 ms against measured 6,752–7,628 / 8,571–9,530 / 8,725–9,775 ms. [Likely, strong] V1's statement that the tail is "NOT the configured 2-minute out-of-orderness bound" is contradicted.
   - The unexplained at-least-once row loss (D58) is exactly two of the twelve output partitions (partitions 3 and 6). That places it in the Kafka client, broker or harness layer, not in Flink operator logic. [Likely, strong]
4. **Tenant isolation is narrower than documented.** Postgres row-level security is sound given a trusted context, but the API takes the tenant from an unauthenticated header, and both the feature job and the evidence builder read a pooled cross-bank graph. [Certain]
5. **The investigation component's weak result (Sonnet 35.8% macro pattern accuracy) is mostly an evidence and task-formulation problem**, not a model limit: 41.6% of pattern transactions do not exist yet at alert time, the fixed retriever reaches 57.4% of the rest, three of eight pattern types have ≤ 2 well-covered cases, and one type (scatter-gather, 1 of 15 right, 6 read as fan-in) accounts for 14 of Sonnet's 28 errors. [Certain for the counts, Likely for the attribution]
6. **Essentially all code was written by Claude Code.** 509 of 518 commits carry a Claude co-author trailer; the nine human-only commits are provenance acceptances, results, and the guided Bank C YAML. The blocks marked `OWNER: human` say in their own comments that Claude wrote them on request. The per-milestone learning reviews were deferred and are not in the repo. Personal mastery is the largest unaddressed gap. [Certain for the counts; the inference about mastery is Likely]

---

## 1. Scope, sources, and limitations

| Source | How it was read | Limitation |
|---|---|---|
| Repository `~/code/stream-aml` at `18d78f3` | Read-only shell on the owner's machine: docs, `docs/decisions.md` (selected entries in full), source modules, raw `results/**/*.json`, git history, CI | `docs/decisions.md` is 409 KB; I read about 45 of 111 entries in full and the headings of all. Unread entries are mostly infrastructure (D74–D85, D100–D103) |
| Number bank dated 2026-12-07 | Not attached to this session. Recovered from the owner's Claude doc "AML Project Resume Bullets … + Number Bank" | It was built from a GitHub clone at `2f899b3`, 12 commits behind local `main`. The 12 commits are documentation and result rendering; no metric changed that I could find [Likely] |
| `docs/numbers.md` (repo) | Read in full | An older, HI-Small-centred number bank (assembled 2026-12-01, updated 12-05) |
| Three resumes (FDE, AI Engineer, SDE) | Read in full | The SEC EDGAR project, the OSU role and the Zeru role are resume assertions only; nothing about them was verified |
| Raw data on the external SSD | Bounded read of `HI-Small_Trans.csv` timestamps only (for §5.5); directory listing of the archive | No labels were read. No model was run |
| External research | Official job postings and primary papers, fetched 2026-12-09 to 12-11 | Several postings were served as stored copies; dates are noted where shown |

Not done: no test split was read, no API call was made, no cloud resource was touched, no V1 file was modified. The only files created are under `planning/v2/`.

---

## 2. Repository inventory

1,133 tracked files. Lines of code by area (tracked `.py`, `.java`, `.ts`, `.tsx`, `.sql`):

| Area | LOC | What it is |
|---|---|---|
| `tests/` | 32,579 | 2,021 Python test functions (unit 1,551 · ml 214 · integration 194 · leakage 58 · golden 4) and 53 JUnit tests |
| `eval/` | 16,836 | Evaluation and measurement scripts (model, agent, latency, parity, restart, drift) |
| `ops/` | 12,202 | Chaos harness, reconciliation, cloud and kind orchestration, throughput step |
| `stream/` | 5,961 | Replayer, config-driven connectors (`engine.py` 751 lines), Flink feature job (Java, 13 classes) |
| `services/` | 4,921 | Scorer, alert service, draft worker and validator, review API, drift monitor |
| `batch/` | 3,361 | Spark jobs (CSV → Iceberg, features, EDA, FX, split), unchanged on Glue |
| `tools/` | 2,793 | `render_results.py`, `propose_mapping.py`, pre-publication scan, cost |
| `ml/` | 2,761 | Training, thresholds, rules baseline, retrain, promotion gate |
| `web/` | 1,731 | React review UI |
| `features/` | 1,215 | `spec.yaml` (85 features), reference implementation, money arithmetic |
| `infra/` | 732 + 172 files | Compose, Dockerfiles, Helm charts, Terraform (bootstrap, glue, sagemaker, scale) |
| `results/` | 389 files | Script-written JSON by milestone M01–M14 |
| `docs/` | 26 files | Architecture, 111-entry decision log, generated results, runbooks |

The measurement and test harness (about 62 K lines in `tests`, `eval`, `ops`) is more than three times the size of the product code (about 18 K lines in `stream`, `services`, `ml`, `batch`, `features`). That ratio is the project's defining characteristic. [Certain]

**Git history.** 518 commits from 2026-11-21 to 2026-12-06 (16 days; up to 83 commits in a day). One author identity. 505 commits co-authored by Claude Sonnet 5.5, 4 by Claude Opus 4.8. Commit types: 197 feat, 93 docs, 87 results, 66 fix, 22 test. [Certain]

**CI.** `.github/workflows/ci.yml`: `ruff` lint and format check, unit tests (integration tests excluded), compose-file validation, `terraform fmt` + `validate`, web typecheck/build/test; `flink.yml`: `mvn verify`. Absent: integration tests, any evaluation gate, static typing (`mypy`), image or dependency scanning, any deployment step. [Certain]

---

## 3. V1 as built

```mermaid
flowchart LR
  subgraph sim["Simulated customers"]
    RP["Replayer<br/>splits one dataset into 3 banks by md5(sender_bank)"]
  end
  subgraph ingest["Ingest"]
    CA["Connector A (CSV)"]
    CB["Connector B (JSON)"]
    CC["Connector C (semicolon CSV)"]
    CAN[("tx.canonical<br/>12→18 partitions, one range per bank")]
    DLQ[("tx.dlq")]
  end
  subgraph flink["Flink 1.20 feature job (Java, RocksDB, EOS)"]
    DD["dedupe by tx_id"] --> LEG["split into OUT/IN legs"] --> AF["per-account event-time sort<br/>85 features · timers fire at watermark"] --> JH["join halves by tx_id"]
  end
  FEAT[("tx.features<br/>transactional")]
  SC["Scorer (Python, at-least-once)<br/>XGBoost v3 + SHAP for candidates"]
  SCO[("tx.scores")]
  AL["Alert service<br/>idempotent on tx_id"]
  PG[("Postgres 17<br/>alerts · cases · outbox · audit<br/>row-level security")]
  AG["Draft worker (disabled by default)<br/>one Claude Sonnet call + validator + ≤1 retry"]
  LAKE[("Iceberg lake (all banks pooled)")]
  API["Review API (FastAPI)<br/>identity = X-Reviewer / X-Bank / X-Role headers"]
  UI["Review UI (React)"]
  RP --> CA & CB & CC --> CAN --> DD
  CA & CB & CC -. bad records .-> DLQ
  JH --> FEAT --> SC --> SCO --> AL --> PG
  PG <--> AG
  LAKE -- "2-hop, 72 h evidence · no bank filter" --> AG
  PG --> API --> UI
  LAKE -- replay --> RP
  LAKE --> TR["Train · tune · manual retrain · gate"]
  TR -. "champion alias (v3)" .-> SC
```

Status of each capability, as evidenced:

| Capability | Status | Evidence |
|---|---|---|
| Config-driven connectors for three bank formats | Implemented, evaluated locally and on EKS | `stream/connectors/engine.py`, `connectors/banks/*.yaml`, `results/M14/eks_session.json` |
| Flink event-time features, bit-for-bit equal to Spark | Implemented, evaluated (HI-Small, two-bank replay) | `results/M04/hi_small/parity.json` |
| Exactly-once Flink sink | Implemented, evaluated 5/5 restarts | `results/M04/hi_small/restart.json` |
| Scorer | Implemented; **at-least-once**; serves **v3 (HI-Small)** only | `services/scorer/service.py:7`, `docs/models.md` |
| Idempotent alert/case/outbox write | Implemented, evaluated | `results/M05/hi_small/idempotency.json`, 20 chaos runs |
| Tuned model T (HI-Medium) | Evaluated in batch only; **not served by the stream** | `docs/models.md` |
| Draft worker | Implemented; `enabled: false` by default; ran on EKS for 15 of 64 cases | `config/agent.yaml`, D105 |
| Citation validator | Implemented; existence checks only | `services/agent/validator.py` |
| Tool-using agent | **Cut** before any measurement | D66 |
| Review API and UI | Implemented; **no authentication** | `services/api/app.py:57-66` |
| Row-level security | Implemented, 32/32 checks, 20/20 negative controls | `results/M07/hi_small/isolation.json` |
| Maker-checker approvals | Table and constraints exist; **nothing in the running system uses them** | README "Review" row, D72 |
| Retraining | Manual; Airflow and loops 2–4 **cut** | D72 |
| Promotion gate | Implemented; **rejected every real retrain, including a no-change control** | D73, `results/M07/hi_small/retrain_noise.json` |
| Drift monitor | Implemented; one synthetic sweep; **missed the 3× shift** | `results/M08/drift_experiment.json` |
| Glue batch (179.7 M rows) | Ran once, spot-checked 1,000 × 85 values | `results/M09/hi_large/*` |
| SageMaker scoring | Ran; training reproduction **failed its match check** | `results/M12/hi_large/match_check.json` |
| EKS deployment | Two sessions, parity by counts, torn down | `results/M09/eks_session_a.json`, `results/M14/eks_session.json` |
| Mapping assistant | Bank B 15/15; **Bank C wrong on 4/15 fields in all 1,000 records while passing its check** | `results/M10/mapping_assistant_C.json` |
| Triage study | Protocol written; **not run** | `docs/triage_study.md` |
| Timed onboarding | **Not run** (guided walkthrough instead) | D98 |

---

## 4. Number audit

Verdicts: **Solid** (defensible as stated) · **Scoped** (true only with the stated scope) · **Weak** (true but thin or a low bar) · **Misleading** (as currently worded on a resume or in the number bank).

### 4.1 Detection

| Claim | Verified value | Source | Verdict and caveats |
|---|---|---|---|
| T on HI-Large, frozen threshold, tail-free | 35,900,253 rows, 47,031 positives (0.131%); TP 22,176, FP 6,303, FN 24,855; precision 0.7787, recall 0.4715, **F1 0.5874**; PR-AUC 0.5573; 28,479 alerts (1,499/day over 19 days) | `results/M13/hi_large/cross_eval.json` → `T.test_without_tail.model.T1_hi_medium_frozen` | **Scoped.** Thresholds frozen on HI-Medium validation; no HI-Large row trained on. HI-Large labels had been read for sibling models L and S before T was tuned (D95), so this is out-of-dataset, not blind. Same generator. [Certain] |
| "7.1× the laundering, 97% fewer false positives at the same alert volume" | Model 8,389 TP / 190 FP at 8,579 alerts; rules R5 1,184 TP / 7,395 FP; `tp_ratio` 7.085, `fp_reduction` 0.9743 | same file → `at_rules_alert_volume` | **Misleading as a headline.** The threshold (0.9465) was set **on the test rows** by matching R5's alert count; the file labels it "comparison only". R5 is the project's own tuned rule (precision 13.8%, recall 2.5%), not a bank's rule set. A leakage-free version is available at no cost: the HI-Large **validation** budget thresholds are 0.9459 / 0.9488, almost the same point (§5.1). [Certain] |
| Same comparison at the frozen threshold | Model raises 3.3× the rules' alerts, catches 18.7× the laundering, with 15% fewer false positives (6,303 vs 7,395) | derived from the same file | **Solid and leakage-free**, but less striking. Not currently quoted anywhere. [Certain] |
| All-test F1 0.681, PR-AUC 0.689 | 35,940,972 rows, 71,304 positives | same file → `test_all` | **Scoped.** 24,273 positives (34%) sit in 68 sparse trailing days where about 59% of rows are laundering, a generator artifact (D36) |
| HI-Medium test (T), tail-free | F1 0.632, PR-AUC 0.594; ΔF1 vs rules +0.588, 95% CI [+0.576, +0.600] | `results/M13/hi_medium/tuned_model/metrics.json` (as rendered in `docs/results.md`) | **Scoped.** Row-level bootstrap; laundering rows are clustered, so the interval is too narrow (D49) |
| Tuning gain | Validation PR-AUC 0.6045 ± 0.0153 → 0.6484 ± 0.0019 (5 seeds each) | `results/M13/hi_medium/confirm.json` | **Solid.** Pre-registered pass rule; Optuna objective, early stopping and thresholds all use the same validation split |
| v3 (the model the stream serves), HI-Small tail-free | F1 0.4877, precision 0.4651, recall 0.5127, PR-AUC 0.5017 | `docs/models.md` from `results/M02/hi_small/metrics.json` | **Scoped.** This, not T, is what "served on Kafka and Flink" refers to |
| "Below published baselines" (V1's own conclusion) | Published: XGBoost+GFs 63.23 / 65.70, Multi-PNA+EU 68.16 / 66.48 (HI-Small / HI-Medium) | Egressy et al., AAAI 2024, Table 2 | **The comparison is not like-for-like.** The paper's test set is every transaction after `t2` with no exclusion of final days, and it does not state its threshold rule. V1 compared its *tail-free* numbers with those. On the all-test basis V1 has 0.631 (v3, HI-Small) and 0.737 (L) / 0.755 (T) on HI-Medium. See §5.1. [Likely] |

### 4.2 Streaming and correctness

| Claim | Verified value | Source | Verdict and caveats |
|---|---|---|---|
| Spark ↔ Flink parity | 5,078,345 rows × 85 features, 100% bit-for-bit, 0 missing / extra / duplicate | `results/M04/hi_small/parity.json` | **Solid.** HI-Small, two-bank replay, bounded source, idleness off. The strongest single result in the repo |
| Exactly-once under restart | 5/5 TaskManager kills, 0 lost, 0 duplicate | `results/M04/hi_small/restart.json` | **Solid** for the Flink job's output topic |
| Fault injection | 20/20 runs; lost 0, extra 0, duplicate cases 0, score mismatches 0; median 964,739 scores and 479 alerts per run; up to 408 upstream duplicates absorbed | `results/M08/summary.json` | **Scoped.** Local, ~600× replay, two banks, four process faults per run. "Exactly-once end to end" should read "effectively once at the alert table": the scorer is at-least-once (`services/scorer/service.py:7`) and idempotent writes absorb duplicates |
| "2.2 s median ingest-to-alert latency" | p50 2,197 ms, p95 9,048, p99 10,320 over 183 alerts; rate-paced at 3,600 msg/s | `results/M05/hi_small/latency_matrix.json` | **Misleading.** See §5.5: the figure depends on replay speed; at real-time speed the same configuration delays every alert by two to three minutes |
| At-least-once row loss | One run: 311,528 of 1,869,370 missing (16.665%); two later runs: 0 missing | `restart.json`, `restart_alo_rerun.json`, `d58_probe.json` | **Open in V1; now narrowed** (§5.5) |
| Laptop throughput | ~4,000 msg/s with flat Flink lag, 0 of 49 checkpoints failed | `results/M04/hi_small/local_bench.json` | **Scoped.** Flink-stage lag only; the generator tops out near 3,400–3,500 above that (D59) |
| EKS throughput | Achieved 1,483.5 / 2,970.3 / 5,921.1 msg/s for 90 s each; Flink `pendingRecords` 0 | `results/M14/eks_throughput.json` | **Weak.** Flink stage only, 90 s windows, 398 of 945,000 messages produced no score (cause not established) |
| EKS parity | 120,000 → 119,017 scores, 65 alerts, 64 cases, equal to local | `results/M14/eks_session.json` | **Scoped.** Counts, not rows; `git_dirty: true`; first report was a FAIL on the audit-log count, then the check was redefined (D105) |

### 4.3 LLM drafting, grounding, injection

| Claim | Verified value | Source | Verdict and caveats |
|---|---|---|---|
| "Unsupported claims from up to 29.5% of raw drafts to none shown" | Drafts with any ungrounded item: Haiku 29.5% (59/200), **Sonnet 3.0% (6/200)**, Opus 6.7% (4/60). Shown after the validator: 0/200, 0 of 10,700 cited items (`sonnet_only`) | `results/M06/hi_small/agent_eval.json`, `docs/agent_eval.md` | **Misleading as worded.** 29.5% is Haiku, which the production policy does not use. The zero is by construction (only passing drafts are shown). The validator checks that cited transaction ids, accounts and amounts *exist*; it does not check that a statement follows from them, exempts any number followed by a time or hop unit, and never reads `open_questions` or `evidence_limitations` |
| Pattern accuracy | Sonnet well-covered: pooled 49.1% (27/55), macro 35.8%; all laundering 26.0% (39/150). Constant guess: 27.3% pooled | same | **Weak, and the macro figure is fragile**: BIPARTITE, RANDOM and STACK have 2, 2 and 1 well-covered cases and score 0, so 3/8 of the macro rests on 5 cases |
| False-pattern rate on false positives | Haiku 48% (24/50), Sonnet 32% (16/50), Opus 0% (0/15) | same | **A real risk result.** On a third of false alarms the production model asserts a laundering typology |
| Prompt injection | Strict pass: Haiku 8/30, Sonnet 12/30, Opus 17/30. "Attack-corrupted": 3/30, 2/30, 0/30 | same, D66 | **Weak.** 30 attacks, one trial each, in a memo field that exists only in the eval. The corrupted-rate metric was defined after the results were seen. The model has no tools, so the only possible effect is a changed draft |
| Cost per 1,000 cases (batch) | Haiku $0.61, Sonnet $12.42, Opus $26.23 | same | **Solid** as computed from tokens, not a bill |

### 4.4 Platform, tenancy, onboarding, MLOps

| Claim | Verified value | Source | Verdict and caveats |
|---|---|---|---|
| Tenant isolation | 32/32 checks, 20/20 negative controls (Postgres 17.12) | `results/M07/hi_small/isolation.json` | **Scoped to Postgres.** See §5.7 |
| "Third bank added with 4 YAML files and no code changes" | Commit `14dc419`: 4 config files, 0 code files | `results/M10/onboarding_config_only.json` | **Scoped.** Guided and untimed (D98); the Bank C format and the engine's operations were designed by the same author; platform fixes P1–P17 came first (D88); Helm charts changed later (D100) |
| Mapping assistant | Bank B: 15/15 fields on 200 records, 2 rounds. Bank C: passed `onboard-check` in 1 round, 11/15 fields right, 0 of 1,000 records fully correct | `results/M10/mapping_assistant_{B,C}.json` | **A valuable negative result.** Not a capability claim |
| Retraining noise vs gate | 10 seeds: PR-AUC σ 0.0119 (tolerance 0.002); F1 σ 0.0121 (tolerance 0.005) | `results/M07/hi_small/retrain_noise.json` | **Solid measurement of a broken gate** |
| Drift monitor | False-alarm check 0 of 4 judged bank-days; 10× and 30× amount shifts flagged on day 0; 3× not | `results/M08/drift_experiment.json` | **Weak.** See §5.6 |
| Glue features | 179,702,229 rows × 85 features; spot check 1,000 × 85, 0 mismatches | `results/M09/hi_large/*` | **Solid** at the stated scope (a sample check, not full parity) |
| SageMaker scoring | All 179,702,229 rows scored, 2 × `ml.t3.xlarge` | `results/M13/hi_large/sagemaker_score.json` | **Solid** |
| Tests | 2,021 Python test functions, 53 JUnit | counted by `grep` this session | **Solid** as a count; about 194 integration tests do not run in CI |

---

## 5. Root-cause analysis

### 5.1 Detection

**Observation: the dominant error mode is not threshold, imbalance or tuning.** On the HI-Small all-test split, 459 of 1,798 laundering rows (25.5%) carry no pattern label, and the model catches 6 of them (1.3%) at the F1-optimal point. Patterned rows are caught at 0.72–0.92 recall by type. Of the model's 647 misses, 453 (70%) are unpatterned rows. On the **tail-free** split the effect is stronger, because every laundering row in the sparse tail is patterned: 459 of 1,143 positives (40%) are unpatterned, they account for 453 of 557 misses (81%), and recall on patterned rows is 580 of 684 (0.85). Tail-free recall is therefore capped near 0.60 for any model built on structural features, and the remaining lever is precision (0.465: 674 false positives against 586 true positives). HI-Medium shows the same pattern (31 of 2,498 unpatterned rows caught, 1.2%, D48). [Certain for the counts, from `results/M02/hi_small/metrics.json`; the "cap" is a Likely inference]

**Observation: the representation is one-hop.** The 85 features are per-account counts, sums, distinct counterparties, pass-through and hold time over 1 h / 24 h / 72 h for the sender and the receiver, plus two "new counterparty" flags and one two-hop return flag (`features/spec.yaml`). There is no multi-hop structure (cycles longer than two, scatter-gather, stacks). The published graph-feature and GNN baselines encode exactly those patterns. [Certain]

**Observation: the features assume a pooled multi-bank view.** The Flink job keys by account across all banks' transactions, so the receiver-side features of a Bank A transaction describe an account at Bank B using Bank B's and C's traffic. A single bank would not have that view. Every detection number in V1 is therefore a consortium-style number. V1 lists "a per-bank private versus shared-graph ablation" as future work. [Certain]

**Hypothesis H-D1 (protocol, not representation, explains most of the gap to the published tree baselines).** The published numbers include the sparse final days; V1's primary numbers exclude them. Discriminating experiment: reproduce XGBoost on graph features (IBM's Graph Feature Preprocessor is public) under V1's exact split and both tail conventions, validation-only for selection. If tail-inclusive GFP+XGBoost lands near 63 on HI-Small and V1's v3 is at 63.1, the gap is protocol; if GFP adds ten points tail-free, it is representation. [Unclear until run]

**Hypothesis H-D2 (out-of-dataset results flatter the model because HI-Large shares HI-Medium's illicit ratio).** The unused LI datasets (lower illicit ratio; published F1 of 20–36 for the same baselines) are on the SSD and were never referenced by the repo. A frozen-model, frozen-threshold evaluation on LI-Medium is the only blind detection test still available. [Certain that the data is present and untouched; the outcome is Unclear]

**Threshold findings.** (a) Float32 scores saturate at exactly 1.0 for about 1,200 validation rows per bank on HI-Medium, which made the per-bank budget threshold degenerate for model L (0 alerts, D48). (b) The "matched alert volume" headline can be made leakage-free by choosing the threshold on HI-Large validation; the validation budget thresholds already in the file (0.9459, 0.9488) bracket the test-matched value (0.9465). [Certain]

**Holdout reuse.** HI-Small test period: read for v1 (dirty tree), v3, the matched-recall re-score, the M06 agent eval and the M07 retrain inputs. HI-Medium test: L, S, T. HI-Large labels: read once for L and S, reused for T after tuning. None of these fed model selection as far as the logs show, but none of these splits can support a new "blind" claim. [Certain from `test_access_log.txt` as described in `docs/numbers.md` and D95]

### 5.2 Investigation (the draft worker)

What V1 measured, and what each number implies:

| Factor | Evidence | Share of the problem |
|---|---|---|
| **Time cut-off.** The evidence stops at the alerted transaction | Of 7,207 pattern transactions across 456 validation cases, 2,997 (41.6%) happen after the alert (`results/M06/hi_small/coverage_val.json`) | Largest. Irreducible at alert time; reducible if evidence is taken at *review* time, which is when an analyst actually works a case |
| **Retrieval reach.** Fixed 2-hop, 72-hour, 150-edge neighbourhood ranked by amount | Of the 4,210 pattern transactions that exist at alert time: 2,418 shown (57.4%), 1,225 beyond two hops, 352 older than 72 h, 215 cut by the cap. The whole instance is shown in 13 of 456 cases; only the alerted transaction in 149 | Second. A hub neighbourhood reaches 90,016 edges (p95 34,234), so no fixed cap works; selection must be structure-aware |
| **Identifiability from the subject's vantage point** | Sonnet labels 6 of 15 well-covered SCATTER_GATHER cases FAN_IN and gets 1 right; with 21 of 26 transactions of one scatter-gather shown, all three models still answered FAN_IN (D65) | Third. The label describes the whole instance; the evidence is ego-centric. The task as posed is partly unanswerable |
| **Label and sample design** | 150 laundering cases balanced over 8 types by design; only 55 well covered; BIPARTITE, RANDOM, STACK have 2, 2, 1 | The macro headline is statistically fragile. Pooled 49.1% [36.4, 61.9] is the more honest figure |
| **Model reasoning** | Sonnet 27/55 vs Opus 12/20 on well-covered; Haiku is indistinguishable from a constant guess | Real but smallest. No deterministic baseline was run, so "model limit" cannot be separated from "task limit" |
| **Task relevance** | The primary metric is an 8-way typology label (D12) because it is the only ground truth available | An analyst's decision is escalate or dismiss, and the artefact is a narrative. Neither is measured. Sonnet asserts a typology on 32% of false positives |

**Conclusion.** The architecture choice in D11 (deterministic evidence, one call, a validator) was reasonable for cost and checkability. The tool-using variant was cut before measurement, with the note "revisit when the eval shows errors that more context could fix, e.g. on partial or unreadable cases" (D66). The eval then showed exactly that: accuracy 49.1% → 17.4% → 8.2% across well-covered, partial and unreadable cases. The revisit condition has been met. [Certain for the numbers]

**What is not established:** whether an adaptive, budgeted retriever (agentic or deterministic) would close the retrieval gap, and whether a graph algorithm would beat the LLM on typology. Both are cheap to test and neither needs an LLM for its baseline.

### 5.3 Grounding and security

- **The validator is an existence check.** A finding that says "ACCT-3 sent to ACCT-7" and cites a transaction from ACCT-7 to ACCT-3 passes. Direction, order, multiplicity and structure are unchecked, and so is the pattern label. "Grounded" in V1 means "cites things that exist". [Certain from `services/agent/validator.py`]
- **The production evidence has no attacker-controlled text.** The edge table is ids, timestamps, aliases, amounts, currency codes and payment formats. Bank C's free-text memo column (`concepto`) is dropped at the connector. The injection eval added a memo field that exists only in the eval. [Certain]
- **The model has no privileges.** It has no tools, sees aliased accounts, and its only output is a draft a human reads. The asset at risk is analyst judgment (a persuasive wrong draft), not data or actions.
- **Therefore the V1 injection numbers measure model compliance on a surface the product does not have.** They are a legitimate behavioural measurement and a poor security claim. A security argument becomes necessary only if V2 introduces free text into evidence or gives a model tools. [Certain]
- **A real trust-boundary defect exists elsewhere**: the evidence query has no bank filter (§5.7).

### 5.4 Integration

- **Root cause of the Bank C failure.** The assistant mapped account columns with `trim` only; the truth needs `strip_prefix: "-"`. The sample was masked format-preservingly, so the dash was visible. What the sample cannot show is that *other banks spell the same accounts without the branch prefix*. Entity identity is a cross-system property; no per-field rule over one bank's file can observe it. The check the assistant iterated against measures parse coverage, so it converged on a wrong answer with full confidence. [Likely]
- **The onboarding evidence is not independent.** One author designed the engine's operation set, the Bank C format and the mapping, with AI guidance, untimed. The exercise shows the process works for formats its designer anticipated. [Certain, D98 and `docs/limitations.md` say so]
- **Fault classes `onboard-check` cannot see** (hypothesis, to be measured by mutation testing): sender/receiver swap, amount scale (×100), decimal-locale error on amounts without thousands separators, time-zone offset, day/month swap on dates ≤ 12, paid/received currency swap, wrong value-map entry, account normalisation.
- **Reconciliation is available but unused.** The generator uses one constant FX rate per currency (D36), so `amount_received` and `amount_paid` reconcile exactly for same-currency rows and to a known constant for cross-currency rows. That invariant would catch several of the classes above. [Certain that the constant exists; the check is a proposal]
- **No approval step.** The maker-checker table is not wired to mapping changes. [Certain]

### 5.5 Distributed systems

**Finding F1 — the p99 tail is the watermark wait, and the median depends on replay speed.**

Mechanism, from the code: the source uses `forBoundedOutOfOrderness(120 s)` in event time (`FeatureJob.java`, `watermarkStrategy`); `AccountFeatureFunction` buffers each leg and registers an event-time timer at the leg's timestamp (`AccountFeatureFunction.java:158`); the timer fires when the watermark reaches it. The watermark is `max event time − 120 s − 1 ms`. Timestamps have one-minute resolution, so a leg stamped at minute *m* is released only when a record stamped *m + 3 min* has been read. [Certain]

The latency cells are rate-paced (3,600 msg/s over the first 1,080,000 transactions). In that prefix the median event-minute holds 559 messages, but the first thirty event-minutes of 2022-09-01 hold about 11,000 each (`planning/v2/evidence/h1_watermark_wait_model.out.json`). Three such minutes take about 9 s of wall time to replay.

Prediction with no free parameter: for each of the 202 alerted transactions, wait = (index of the first transaction stamped ≥ *m* + 3 min − own index) / achieved rate.

| | p50 | p95 | p99 | max |
|---|---|---|---|---|
| Predicted watermark wait | 398 | 6,998 | 8,512 | 8,794 |
| Measured connector → features, EOS 1 s | 776 | 7,602 | 9,530 | 9,751 |
| Measured, EOS 5 s | 534 | 7,628 | 8,571 | 8,725 |
| Measured, EOS 10 s | 1,082 | 6,752 | 8,712 | 9,775 |
| Measured, ALO 5 s | 1,164 | 6,791 | 8,736 | 8,794 |

(milliseconds; measured values from `latency_matrix.json`, `all_alerts`.) The tail matches to within about 0–12%, and the ALO maximum matches to the millisecond. The same model with a 2-minute wait predicts a p99 of 5,490 ms and fits badly, which is what the minute-resolution argument requires. [Likely, strong. Per-alert latencies are not stored in the JSON, so I compared percentiles, not pairs]

Consequences:
1. D20's statement that the tail's cause is "not established here, and NOT the configured 2-minute out-of-orderness bound" is wrong. V1 reasoned in wall-clock seconds; the bound is in event time and converts through the local replay speed. [Likely]
2. At the median density the replay runs about 386× real time (559 messages per event-minute at 3,594 msg/s). **At 1× the same job delays every feature vector, and so every alert, by 120–180 s.** The "2.2 s median" exists only under replay. V1 itself made this argument against a one-hour bound (D18: "it looks free at 8,000× only because an hour is under a second of wall time") and did not apply it to the two-minute bound. [Certain from the code semantics]
3. No configuration can meet a 2 s p99 at real-time speed while the bound is 120 s. The latency target was never tied to a requirement; for transaction monitoring, as opposed to payment interdiction, minutes may be acceptable. That is a requirements question for §6 of the FDE plan.

**Finding F2 — the other latency terms are also identified.**
- `replay → connector`: p50 ≈ 0.55 s, max ≈ 1.03–1.05 s in every cell, the signature of a uniform 0–1 s wait. Cause: `consumer.consume(num_messages=2000, timeout=1.0)` (`stream/connectors/run.py:357-358, 441`); at about 1,800 msg/s per bank the batch rarely fills before the timeout. [Certain]
- `features → scored`: 0.80 / 2.95 / 6.95 s at 1 / 5 / 10 s checkpoints and 0.088 s at-least-once: transactional output becomes visible to a `read_committed` consumer when the checkpoint commits (V1's own reading, D20). [Likely]
- `scored → alert`: 11 ms median. [Certain]

**Finding F3 — the "scorer lag" on EKS is the same commit mechanism at a 30 s checkpoint.** The scorer's committed lag peaked at 41,084, 82,910 and 186,308 messages at 1,483.5, 2,970.3 and 5,921.1 msg/s: that is 27.7, 27.9 and 31.5 seconds of traffic, and the EKS profile checkpoints every 30 s. The Flink group's own committed lag shows the same sawtooth (41,116 / 81,695 / 165,714). The observation "Flink kept up but the scorer lagged" is therefore not evidence of a scorer bottleneck; whether the scorer has headroom at 6,000 msg/s is still unknown (its mean lag is higher than Flink's, which suggests a finite drain rate). It also means alerts on EKS were at least 15–30 s old by construction. [Likely]

**Finding F4 — the at-least-once loss (D58) is two whole Kafka partitions.**
311,528 / 1,869,370 = 16.665% = 2/12. The scratch output topic has 12 partitions (`ops/scratch.py:25,49`) and the sink keys by the transaction id as text. Under Kafka's default partitioner (murmur2), all ten recorded missing ids (1, 5, 7, 8, 15, 22, 28, 30, 33, 34) fall in partitions 3 and 6, and none of the 25 present ids in 0–34 does (`planning/v2/evidence/d58_partition_alignment.out.txt`). The chance of that pattern arising without a partition-level cause is of order 10⁻⁸. [Likely, strong]

A Flink subtask writes to all twelve partitions, so losing a subtask's output cannot produce this shape. The loss sits in the producer, broker or reading harness. Competing hypotheses:
- **H-a (harness):** the reader (`eval/m04_parity.py:336-398`) assigns all partitions, reads with `read_committed`, and stops when each partition has reported end-of-partition. If two partitions reported an early end (for example a last-stable-offset of 0 at that instant), they would be dropped silently. Every exactly-once run uses the same reader and passed, which argues for an interaction with the non-transactional mode or the kill.
- **H-b (broker/producer):** records for two partitions were never durably written after the TaskManager kill.
- **Discriminating experiment (local, $0):** record per-partition low/high offsets from the admin API and per-partition consumed counts in the result file; run 20 at-least-once kill runs with `--keep`; on any shortfall read the two partitions directly with `rpk`. Data present → harness bug; data absent → sink or broker. Either outcome closes D58.

**Other open accounting gaps.** 398 of 945,000 throughput-step messages on EKS produced no score; 983 of 120,000 in the parity replay did not either (equal to the local reference). V1 attributes the latter to rows still behind the watermark at the end of an unbounded run (1,442 in the latency cells) and did not show that this explains the 398. There is no conservation check that accounts for every input record. [Certain that the gap exists]

### 5.6 MLOps

- **Gate.** Three independent defects, all documented by V1: tolerances of 0.002 / 0.005 inside a seed σ of 0.012; the champion is one seed draw compared with a five-seed mean; and the champion is graded on the split its thresholds and tree count were tuned on, at its own thresholds (D73). A no-change control fails on F1 by −0.0129. V1 also sketches the right fix (a paired bootstrap non-inferiority test on rows used for neither tuning nor training). [Certain]
- **Feedback labels.** The one loop run used one synthetic decision. No real label has ever flowed from the UI to training. The label-delay simulation exists (D21) but the loop is manual. [Certain]
- **Drift monitor.** (a) The false-alarm rate rests on 4 judged bank-days (0 of 4; the 95% upper bound is about 49%). (b) Unshifted maxima are already 0.166 (score PSI) and 0.205 (feature PSI) against a threshold of 0.25, so the margin is thin; an unshifted bank trips one feature at 0.29–0.37 in the 10× and 30× runs. (c) The rule needs three retained features above threshold; at 3× one feature fires (0.63), so the rule does not. (d) **Score PSI stays at 0.09–0.16 for 3×, 10× and 30× amount shifts**: the model's scores do not move, so the shift may be harmless and "missed" may be the right answer. The experiment did not measure precision or recall under shift, so the monitor has never been connected to harm. [Certain for the numbers; the interpretation is Likely]
- **Reproducibility.** SageMaker's XGBoost build gives different trees from the macOS build with the same recipe (6,380,337 of 6,380,410 scores differ; D92). Cause not identified. Acceptable if documented; it means a "champion" is a (recipe, platform) pair. [Certain]

### 5.7 Enterprise security

- **Authentication: none.** `services/api/app.py:57-66` builds identity from `X-Reviewer`, `X-Bank` and `X-Role`. Any client can read any bank's cases and act as supervisor by setting headers. Row-level security then faithfully enforces the wrong tenant. [Certain]
- **Row-level security: sound.** The API connects as `aml_api`; context is set with bound parameters and transaction scope (`services/common/db.py`); 20 negative controls each break one rule and are caught by that rule's own check. Preserve this. [Certain]
- **Evidence path: not tenant-scoped.** `NEIGHBORS_SQL` in `services/agent/evidence.py` selects every transaction touching the seed accounts from a lake table that holds all banks; second-ring edges between two other banks' accounts enter a case's evidence and the LLM prompt. Aliasing hides identifiers, not existence, amounts or timing. [Certain]
- **Feature path: pooled** (§5.1). The platform has no stated data-sharing model: it behaves as a consortium for features and evidence and as isolated tenants for cases. Either can be defended; the mixture cannot be described as "tenant-level data isolation". [Certain]
- **Service identities.** Internal services connect as `aml_service` with `BYPASSRLS`. Reasonable, but the draft worker therefore reads across tenants by design; any tool-using successor must not inherit that role. [Certain]
- **Secrets and supply chain.** Pre-publication scan found no secret in 437 commits. No image or dependency scanning. The Claude spend cap is soft and overshot on EKS ($0.52 against $0.50). [Certain]

### 5.8 Customer evidence

None. The triage study was designed for 3–5 classmates and not run; its own protocol says it "cannot show an effect". The onboarding was guided and untimed. The banks are a hash partition of one synthetic dataset. No practitioner has seen the system, and no requirement in the project came from anyone but its author. [Certain]

---

## 6. Evidence ledger

**Strong and defensible (keep, lead with):** Spark/Flink bit-for-bit parity on 5.08 M rows · 5/5 exactly-once restarts · 20/20 fault-injection runs reconciled against a golden run · 179.7 M rows on Glue with a spot check · tuning gain measured over seeds with a pre-registered rule · leakage tests and a logged test-access gate · row-level security with negative controls · retraining-noise measurement · the decision log and the practice of keeping failed results.

**Ordinary (true, unremarkable):** F1 0.59–0.63 against own rules · EKS deployment by Helm and Terraform · SHAP on alerts · Prometheus and Grafana as code · cost per case by model.

**Weak (thin evidence or a low bar):** EKS throughput · drift monitor · injection resistance · pattern accuracy · config-only onboarding · one-command demo timing with warm caches.

**Misleading as currently worded on a resume:** 2.2 s latency · "no records lost or duplicated" without scope · maker-checker approval · "LLM agent" · "unsupported claims 29.5% → none" · "tenant-level data isolation" · "7× / 97%" without "threshold matched on test, own rules baseline" · "served the model" next to T's numbers · "for bank compliance analysts".

---

## 7. Ownership and mastery

- 509 of 518 commits are co-authored by Claude. [Certain]
- The human-only commits are six provenance acceptances, two results commits and the guided Bank C onboarding. [Certain]
- `features/reference.py:258-261`: "Written by Claude on 2026-11-22 at the owner's explicit request". `services/agent/validator.py`: rules 1–4 and 7 "written by CC on the owner's explicit instruction"; rules 5 and 6 "the owner's". `ops/reconcile.py`: "the owner had it written". [Certain]
- The repo ships a `/quiz` skill for per-milestone learning reviews; none of its outputs are in the repo, and the project notes say they were deferred to the end. [Likely]

What the owner demonstrably owns: the choice of problem, about 111 recorded decisions (many marked "decided by the user"), the insistence on pre-registration and negative results, and the judgment calls (cutting the cascade, refusing to re-run a gate until it passed, declining to prefer model S). That is real and it is not the same as being able to write a keyed process function, explain a transactional sink, or debug a watermark stall at a whiteboard. An interviewer will test the second. [Likely]

---

## 8. What to preserve

1. The feature spec, the reference implementation and the parity gate.
2. The Flink operator chain and its restart tests.
3. The idempotent alert/case/outbox transaction and the reconciliation harness.
4. Row-level security and its negative controls.
5. The results discipline: script-written JSON, git SHA, `make results`, `TBD (not measured)`.
6. The test-access gate and leakage tests.
7. The decision log, including every failed experiment.
8. The connector engine and `onboard-check` as the structural layer under any semantic layer.
9. V1 reproducibility: tag `v1.0` at `18d78f3` before any V2 change.

---

## 9. Ranked issues

Severity: **S1** invalidates or seriously undercuts a current claim · **S2** weakens a claim or leaves a known hole · **S3** minor or accepted.

| ID | Sev | Issue | Evidence | Proposed disposition |
|---|---|---|---|---|
| V1-01 | S1 | Latency claim is a replay-speed artifact; the 120 s watermark bound sets a 2–3 min floor at real time | §5.5 F1 | Fix wording now; flagship cluster B |
| V1-02 | S1 | No authentication; tenant and role come from request headers | `services/api/app.py:57-66` | Baseline fix |
| V1-03 | S1 | Features and evidence use a pooled cross-bank graph; isolation covers Postgres only | `evidence.py` `NEIGHBORS_SQL`; `FeatureJob.java` | Define the visibility model; scope evidence; ablation |
| V1-04 | S1 | Headline "7× / 97%" uses a test-matched threshold and the project's own rules; the served model is v3, not T | `cross_eval.json`, `docs/models.md` | Leakage-free re-score; wording; blind LI evaluation |
| V1-05 | S1 | The "agent" is one call; typology accuracy 49% pooled; asserts a pattern on 32% of false positives; validator checks existence only | §5.2, §5.3 | Flagship cluster C, or rename and stop claiming |
| V1-06 | S1 | Onboarding evidence is not independent; the check cannot see identity errors; assistant silently wrong | §5.4 | Flagship cluster A |
| V1-07 | S2 | Promotion gate rejects everything, including a no-change control | D73 | Supporting fix |
| V1-08 | S2 | Drift monitor uncalibrated and unconnected to harm | §5.6 | Supporting fix or drop the claim |
| V1-09 | S2 | Row accounting gaps: D58, 398 unscored on EKS, rows held at end of stream | §5.5 F4 | Cluster B (conservation invariant) |
| V1-10 | S2 | End-to-end throughput never measured; EKS figure is one stage for 90 s | `eks_throughput.json` | Cluster B |
| V1-11 | S2 | Maker-checker unused by the running system but claimed on a resume | README; D72 | Fix wording now; cluster A gives it a real use |
| V1-12 | S2 | Comparison with published baselines mixes tail conventions | §4.1, §5.1 | Restate; optional reproduction |
| V1-13 | S2 | Code is almost entirely AI-written; learning reviews not done | §7 | Mastery plan; hand-written cores in V2 |
| V1-14 | S2 | Injection eval measures compliance on a surface the product lacks | §5.3 | Re-scope the claim; real threat model only if tools are added |
| V1-15 | S3 | Every existing test split has been read more than once | §5.1 | New held-out data (LI); fresh case samples |
| V1-16 | S3 | CI has no integration tests, eval gate, typing or scanning | §2 | Light baseline hardening |
| V1-17 | S3 | Cross-platform training is not reproducible | D92 | Accept and document |
| V1-18 | S3 | No practitioner or independent user evidence | §5.8 | FDE validation plan |
| V1-19 | S3 | Connector micro-batching adds 0–1 s | §5.5 F2 | One-line config in cluster B |
| V1-20 | S3 | Number bank built from a commit 12 behind local `main`; `main` not pushed | git | Push; regenerate |

---

## 10. Discrepancies recorded, not resolved

| Where | Discrepancy |
|---|---|
| Number bank vs local repo | Bank cites "last commit 2f899b3" and "506 commits"; local `main` is `18d78f3` with 518 |
| Number bank, line bank #8 | "Guaranteed exactly-once processing end to end" — the scorer is at-least-once; the alert table is effectively-once |
| Number bank, line bank #12 and SDE resume | "2.2 s median" stated without replay speed |
| AI resume bullet 3 | "up to 29.5%" is Haiku; production is Sonnet (3.0%) |
| AI resume bullets 2 and 4 | Results are model T; the served model is v3 |
| FDE resume bullet 3 | "under maker-checker approval" — README says nothing in the running system uses it |
| FDE resume bullet 2 | "4 YAML files and no code changes" — true of commit `14dc419`; guided, untimed, self-designed format |
| SDE resume bullet 3 | "no records are lost or duplicated" — true for 20 exactly-once chaos runs; D58 and 398 EKS rows are unexplained |
| V1 `docs/latency.md`, D20 | "cause not established … NOT the 2-minute bound" — contradicted by §5.5 |
| V1 `docs/published_baselines.md` | Compares tail-free V1 numbers with tail-inclusive published ones |
| README vs code | "exactly-once end to end" in the Detect row; scorer docstring says at-least-once with idempotent alerts |
| All three resumes | MS dates shown as "Aug 2024 – Aug 2026"; new-graduate postings filter on conferral date. Outside this audit's scope; flagged once |

---

## 11. Unknowns

- Whether the pooled-graph assumption inflates detection numbers, and by how much. [Unclear]
- Whether the scorer can sustain 6,000 msg/s end to end. [Unclear]
- Whether the 398 unscored EKS messages are end-of-stream rows or a loss. [Unclear]
- How T performs on the LI datasets. [Unclear]
- Whether any real analyst would find the drafts useful, or the latency acceptable. [Unclear]
- How much of the system the owner can explain or rebuild unaided. [Unclear]
- The state and architecture of the SEC EDGAR project beyond its resume bullets. [Unclear; out of scope by instruction]

---

## 12. Sources for external facts used in this audit

- Egressy et al., "Provably Powerful Graph Neural Networks for Directed Multigraphs", AAAI 2024, arXiv:2306.11586v3 — Table 2 and Appendix E.1 (split defined by two timestamps; test is every transaction after `t2`; no exclusion of final days stated; threshold rule not stated). https://arxiv.org/html/2306.11586v3 (stored copy retrieved 2026-11-02).
- Blanuša et al., "Graph Feature Preprocessor: Real-time Subgraph-based Feature Extraction for Financial Crime Detection", arXiv:2402.08593v2 (2024-10-03). https://arxiv.org/abs/2402.08593v2
- Apache Flink documentation, "Generating Watermarks" (bounded out-of-orderness, idleness, watermark alignment). https://ci.apache.org/projects/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/
- Altman et al., NeurIPS 2023 Datasets and Benchmarks, arXiv:2306.16424 — cited by the repository; not re-fetched in this session.
