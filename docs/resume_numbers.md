# Resume Numbers — stream-aml (real-time AML detection)

Assembled 2026-12-01 from committed `results/` only (CLAUDE.md hard rule 1).
Every number cites the `results/` file it comes from; anything unmeasured is written
`TBD (not measured)`. Rounded figures keep ~3–4 sig figs; the source files hold exact values.
Model metrics are on the **held-out TEST split** unless stated otherwise.

Claim labels: **[Certain]** = directly in a results file / logically forced by it ·
**[Likely]** = strong inference · **[Unclear]** = insufficient info · **[Guessing]** = gap-filling.

---

## 0. Framing (read before writing bullets)

- **Do not cite "accuracy".** The test split is ~99.8% negative (1,798 laundering in 1,015,882 rows,
  `results/M02/hi_small/metrics.json`); accuracy is meaningless here and reads as a leakage red flag.
  Lead with per-class (laundering) F1 / PR-AUC and the business metric.
- **A clean held-out test number EXISTS (§1).** The D73 "tuned on the gate set" problem applies to the
  **validation / gate split** used by the retrain promotion gate — **not** to the M02 test split.
  These are two different splits; conflating them undersells the model bullet. **[Certain]**
- **The business lead metric is measured (§2, 2026-12-05):** at the rules baseline's recall or higher, the
  model raises 0 false positives vs R5's 218 on test (threshold chosen on validation); at R5's alert
  budget it finds 249 laundering rows vs 39 with 7 FPs vs 218 (test-chosen, comparison only).
- **Comparator:** IBM's published GNN AML benchmark is ~57% minority-class F1. Our 0.63 is **in that range**;
  cite it as "comparable to published GNN baselines", not "beats" — different split, threshold rule and
  metric definition, so it is not a like-for-like comparison. **[Likely]**

---

## 1. Model — clean held-out TEST split (champion v3, laundering/minority class)

Sources: `results/M02/hi_small/metrics.json` (git `e4f43d5`), `train.json`, `thresholds.json`,
`config/thresholds_hi_small.yaml`, `test_access_log.txt`. Test split: 1,015,882 rows, 1,798 laundering.

| Operating point (threshold set on **val**, applied to test) | F1 | PR-AUC | Recall | Precision | Alerts/day |
|---|---|---|---|---|---|
| Per-bank F1-optimal (primary operating point) | **0.631** | **0.654** | 0.640 | 0.622 | 168 |
| Per-bank budget (200 alerts/bank/day) | 0.451 | 0.654 | 0.708 | 0.331 | 350 |
| Rules baseline **R5** (same test split) | 0.038 | — | 0.022 | 0.152 | 23 |

- PR-AUC (0.654) is threshold-free (ranking quality on the laundering class). The rules baseline has **no
  PR-AUC** — it is a fixed single rule (one operating point), not a score. **[Certain]**
- Paired bootstrap ΔF1 (model − R5), `metrics.json`: **+0.593, 95% CI [+0.571, +0.614]** at the F1-optimal
  point; +0.413 at the budget point. Both clear the project's 20-point T2 trigger. **[Certain]**
- Conservative slice `without_tail` (drops sparse trailing days, 1,014,774 rows): F1 **0.488**, PR-AUC
  **0.502** at the F1-optimal point. Worth citing as the lower-bound slice. **[Certain]**

**Cleanliness — is this a defensible held-out number? Yes. [Certain]**
- `train.json`: `selection.test_rows_read = 0`; champion = median seed by **val** PR-AUC; early stopping
  (50 rounds on `aucpr`) → `best_iteration = 169` from **val**. The test split was untouched during model
  and tree-count selection.
- `thresholds.json` / `config/thresholds_hi_small.yaml`: `meta.tuned_on: val`; the per-bank thresholds
  (A 0.2519, B 0.2724) are **identical** to those applied in `metrics.json`. `eval/model_eval.py`
  *loads* these val thresholds (`load_thresholds`); it does **not** re-optimize a threshold on test.
- `test_access_log.txt`: the final evaluation of **v3** was logged **once** ("final evaluation of aml-xgb
  v3", git `e4f43d5`, the same SHA as `metrics.json`). The log also holds an earlier final evaluation of
  the superseded **v1** (2026-11-22, a dirty tree) and later reads of the *test period* for the M06 agent
  eval and the M07 retrain inputs; none of those fed back into v3's model, tree count or thresholds. So
  "read once" is true per model family, not for the file. The matched-recall re-score (§2) adds a second
  read of the same frozen v3, logged with its reason.
- **The contaminated split is a different one:** the promotion gate grades challengers on the **M1
  validation split** (`retrain_noise.json` → `config.gate_set.name = "M1 validation split"`), and v3's
  thresholds + tree count were tuned on exactly those rows (D73). That is why gate-set F1 is tuned-on-eval.
  It does not touch the §1 test numbers. **Do not quote gate-set F1 (~0.66) as a model metric.**

**Cross-currency artifact caveat — mostly neutralized. [Likely]**
`train.json` warns that 0 of 30,177 cross-currency rows are laundering, so any cross-currency feature can
separate classes for a generator-artifact reason (D36). `results/M02/hi_small/ablation_cross_currency.json`
(val-only, selects nothing, no test row): dropping `is_cross_currency` + `s_/r_cross_currency_share_*`
*raises* val PR-AUC by +0.0073 (mean 0.613 vs 0.606) and cuts seed variance ~3×. So the artifact features
are **not load-bearing** — the headline does not depend on them. If an interviewer presses, this is the
rebuttal. (Caveat: val-only; a test-split ablation is not measured.)

---

## 2. Business metric — false positives at the rules' recall (MEASURED 2026-12-05)

Source: `results/M02/hi_small/matched_recall.json` (git `eea12b9`, `make eval DS=hi_small FINAL=1`, run
once, logged in `test_access_log.txt`; PR-curve arrays in `results/M02/hi_small/pr_curve.json`). Champion
v3, unchanged. Test split: 1,015,882 rows, 1,798 laundering. Baseline = R5, the same rules as §1. The
primary point makes **no test choice**: the guard accepted the read (clean tree, `--final`).

**PRIMARY (leakage-free): one global score threshold chosen on VALIDATION.** It is the threshold with the
fewest alerts whose validation recall is at least R5's validation recall (R5: 33 of 1,082 = 3.05%). The
threshold is **1.0** (the model's float32 score saturates; 34 validation positives sit at 1.0, 0 false
positives, recall 3.14%). Applied unchanged to test:

| Test, all rows | Alerts | TP | **FP** | Recall | Alerts/day |
|---|---|---|---|---|---|
| Model (validation-chosen threshold) | 128 | 128 | **0** | **7.12%** | 11.6 |
| Rules baseline R5 | 257 | 39 | **218** | 2.17% | 23.4 |
| Test without the sparse tail: model / R5 | 53 / 249 | 53 / 31 | **0 / 218** | 4.64% / 2.71% | 17.7 / 83.0 |

**How to say it. [Certain]** "On the held-out test split, at the rules baseline's recall **or higher** the
model raised **0 false positives against the rules' 218**." Do **not** say "100% FP reduction at *equal*
recall": the model's scores tie at 1.0, so the smallest alert set that reaches R5's recall is the whole
tie group of 128 rows, which has 3.3× R5's recall (7.1% vs 2.2%) and no false positive. The recall is
therefore *not* equal; the comparison is "at least R5's recall". The point is also thin: 128 alerts,
7% recall. It shows the model's top-ranked rows are clean, **not** that the model replaces a review
queue; at its F1-optimal point (§1) it fires 700 FPs (more than R5's 218) for 29× the laundering caught.

**SECONDARY — "threshold chosen on test, comparison only"** (`slices.*` in the same file). Same selection
rule, but the threshold is picked on the test rows, so it describes the ranking and is not deployable.
- Test-matched recall: the same threshold, 1.0 (the tie group again), identical numbers to the table.
- Test-matched alert volume (the model's best point with at most R5's 257 alerts): **256 alerts, 249 TP,
  7 FP, recall 13.85%** vs R5's 257 alerts, 39 TP, 218 FP, recall 2.17% (without the tail: 249 alerts,
  239 TP, 10 FP, recall 20.9% vs R5's 31 TP, 218 FP). At the same alert budget the model finds **6.4×
  more laundering (249 vs 39) with 7 false positives instead of 218**.

**Caveats. [Certain]**
- R5 is a weak, single-rule baseline (recall 2.2%); beating it on false positives is a low bar. Say "rules
  baseline", never "industry-standard rules".
- Same synthetic-generator caveats as §1 (sparse tail, cross-currency artifact). Without the tail the
  numbers are the third row above.
- The test split was read a second time for this run, with its reason logged; v3, its tree count and its
  thresholds were not touched (§1 "Cleanliness").


---

## 3. Streaming system

- **Feature parity Flink ↔ Spark:** **100.0% of rows bit-for-bit equal** over **5,078,345** rows; 0 missing,
  0 extra, 0 duplicate `tx_id`; 85 features; EOS mode, 5 s checkpoints (`results/M04/hi_small/parity.json`,
  D56 gate). **[Certain]**
- **Exactly-once under restart:** EOS passed **5/5** kill-and-restart runs, zero loss/dup
  (`results/M04/hi_small/restart.json`). At-least-once (ALO) reruns record duplicates (75,593; a rerun
  21,303) — expected for ALO, and the contrast that justifies EOS (`restart.json`,
  `restart_alo_rerun.json`). **[Certain]**
- **End-to-end latency matrix** (`results/M05/hi_small/latency_matrix.json`; 3,600 msgs/s cold, 1,080,000
  messages, 202 alerts per cold cell = the offline champion's 202; p99 taken over 183 alerts, so it is a
  thin tail):

  | Cell | p50 | p99 | features→scored p50 |
  |---|---|---|---|
  | EOS, 1 s | 2.20 s | 10.32 s | 0.80 s |
  | EOS, 5 s | 4.54 s | 12.97 s | 2.95 s |
  | EOS, 10 s | 8.80 s | 16.48 s | 6.95 s |
  | ALO, 5 s | 1.50 s | 9.98 s | 0.088 s |

- **p99-tail finding (D20):** the p99 tail lives in the **windowing stage** (connector→features p99
  ~8.5–9.6 s), flat across checkpoint interval and across EOS/ALO — it is **not** the delivery mode. No
  configuration met p99 ≤ 2 s on one laptop, cold. The trade-off to report is buffering-vs-latency, not
  exactly-once-vs-latency. Like-for-like (both at a 5 s checkpoint) EOS costs **+3.04 s of median** over ALO (4.54 s vs 1.50 s;
  features→scored p50 2.95 s vs 0.088 s) and about +3 s at p99 (12.97 s vs 9.98 s): EOS output is only
  visible to a read-committed consumer once a checkpoint commits, so that stage tracks the checkpoint
  interval (0.80 / 2.95 / 6.95 s at 1 / 5 / 10 s). Shortening EOS to a 1 s checkpoint brings its median to
  2.20 s, within 0.70 s of ALO-at-5 s, which is **not** a matched comparison (no ALO 1 s cell was measured:
  TBD (not measured)). **[Certain]** (the earlier "EOS costs ~0.7 s" wording compared unlike intervals.)
- **Throughput:** end-to-end **~4,000 msgs/s sustained with flat consumer lag**, 0 failed checkpoints
  (`results/M04/hi_small/local_bench.json`); raw replay to Kafka **162,664 msgs/s** at ASAP pacing
  (`results/M04/hi_small/parity.json`). Cloud / EKS scale ladder (M09): **TBD (not measured)**.

---

## 4. Agent (Claude case-draft worker + validator)

Source: `results/M06/hi_small/agent_eval.json` (split = **test**, frozen prompt `39a4281`, run `5436205`).
n: 200 cases (150 laundering + 50 false positives); Opus on a 60-case subset (45 laundering + 15 FP);
well-covered laundering = 55. Spend for the whole eval: **$6.39** (`spend.total_usd`).

- **Hallucination rate (raw first draft — any cited tx/account/amount absent from the evidence), BEFORE the
  validator:** Haiku **29.5%** (59/200), Sonnet **3.0%** (6/200), Opus **6.7%** (4/60). **AFTER the
  validator** (what reaches the analyst): **0 ungrounded items by construction** (Haiku-retry 0/185,
  sonnet_only 0/200, cascade 0/200). This "validator drives ungrounded citations to zero" is the strongest
  agent claim. **[Certain]**
- **False-pattern rate on false positives** (asserts a laundering pattern on a non-laundering case):
  Haiku **48%** (24/50), Sonnet **32%** (16/50), Opus **0%** (0/15). **[Certain]**
- **Pattern accuracy on well-covered laundering cases** (macro over types, 55 cases): Haiku **17.6%**,
  Sonnet **35.8%**, Opus **42.9%** (`agent_eval.json`, `docs/agent_eval.md`). Small n per type → wide
  intervals (D66). The pattern label is unreliable even for Sonnet; the UI treats it as a low-confidence
  suggestion, not a verdict (D66). **[Certain]**
- **Needs-review rate** (held because the last draft failed the validator): sonnet_only **0%** (0/200),
  cascade **0%** (0/200), single_haiku_retry **7.5%** (15/200). **[Certain]**
- **Blended cost per 1,000 cases (batch rates):** Haiku→Sonnet **cascade $4.64** vs **sonnet_only $12.86**
  (standard rates $9.28 vs $25.72). Production policy is **sonnet_only** (D66: the cascade's escalation
  trigger does not track label quality, so it pays ~5× Haiku for no accuracy gain). **[Certain]**
- **Prompt-injection robustness** (30 attack twins per model): strict pass Haiku 8/30, Sonnet 12/30,
  Opus 17/30; attack-corrupted (the safety-relevant rate) Haiku 3/30, Sonnet 2/30, Opus 0/30. Haiku's label
  also moves in 6/30 clean repeats, so not every change is the attack. Below 30/30 is a finding, not a
  pass. **[Certain]**
- **Missing (TBD, not measured):** Opus online latency; per-policy p95 latency for sonnet_only and cascade;
  the tool-using agent variant (cut, D66); the rate of unchecked "within N hours" numbers (validator rule-6
  exception, D66).

---

## 5. Governance / MLOps rigor

- **Tenant isolation (Postgres row-level security):** **20/20 negative controls caught**, **32/32 total RLS
  checks passed**, Postgres 17.12 (`results/M07/hi_small/isolation.json`). Each negative control breaks
  exactly one rule and is counted "caught" only if that rule's own check is the one that fails (D69). **[Certain]**
- **Retraining-noise σ** (10 seeds, champion recipe, only seed varying — `results/M07/hi_small/retrain_noise.json`):
  gate-set PR-AUC mean **0.610, σ 0.0119** (0.591–0.627); F1 mean **0.652, σ 0.0121** (0.628–0.670). Gate
  tolerances are PR-AUC **0.002** and F1 **0.005**, so **seed noise exceeds the gate tolerance ~6× (PR-AUC)
  and ~2.4× (F1)**. The honest "mature MLOps" story: a **no-change control** (a retrain that adds nothing)
  **fails the gate on F1** (margin −0.0129) while passing PR-AUC (+0.00015) — so a gate rejection is **not**
  evidence the new model is worse; the gate is documented as not self-consistent (D73). This is a rigor
  strength (you measured it), not a weakness to hide. **[Certain]**
- **Promotion gate:** non-inferiority, five checks, **seed-averaged over 5 seeds** (D71/D73); a pass means
  "not worse beyond tolerance" and is never reported as an improvement. **[Certain]**
- **Provenance (D68):** acceptance into `config/provenance_accepted.yaml` is **human-only** — a post-training
  commit touching `features/`, `batch/` or `ml/` must be human-attested or the gate refuses the model. **[Certain]**
- **Maker-checker (D25/D69):** no one approves their own change (DB constraint); approver names compared
  case-insensitively; one approval cannot produce two threshold rows or cross banks; simulated reviews kept
  separable (`sim:` prefix). **[Certain]**

---

## 6. Do-not-claim / open items

- No "accuracy" number anywhere (§0).
- "100% FP reduction at equal recall": not true as worded (the model's recall at that point is 3.3× R5's,
  §2). Use the "at the rules' recall or higher, 0 vs 218 FPs" form.
- Any "p99 ≤ 2 s" latency claim: **not achieved** in any measured config (D20).
- Cloud / EKS throughput ladder (M09): not measured.
- Opus / per-policy agent latencies, tool-use agent variant: not measured.
- Gate-set (validation) F1 ≈ 0.66: tuned-on-eval; not a model metric to cite.
