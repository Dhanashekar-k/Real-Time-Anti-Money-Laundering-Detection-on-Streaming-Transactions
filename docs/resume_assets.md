# Resume assets — stream-aml

Every number here is copied from [`resume_numbers.md`](resume_numbers.md) (which cites its `results/` file).
`TBD (not measured)` means the number does not exist yet; do not fill it from memory.
Labels: **[Certain]** directly in a results file · **[Likely]** inference · **[Unclear]** · **[Guessing]**.

## 0. Read first: wording you must not use

| Do not write | Why | Write instead |
|---|---|---|
| "nightly retraining", "Airflow pipeline" | `make airflow` is a stub, there are no DAGs; the retrain → gate → approve loop is run by hand (D72) | "retrain-to-promotion loop with a promotion gate" |
| "React review UI", "analyst dashboard" | `make ui` is a stub, there is no `web/` | omit, or "maker-checker approvals in Postgres" |
| "accuracy" of any kind | split is ~99.8% negative | F1 / PR-AUC on the laundering class |
| "hallucination rate 0" | the validator checks that cited ids, accounts and amounts exist in the evidence. It cannot catch vague or wrong reasoning, and the pattern label is unreliable | "ungrounded citations 0 after the validator" |
| "beats the published GNN" | the IBM benchmark (~57% F1) uses a different split, threshold rule and metric definition | "in the same range as published GNN baselines" |
| any gate-set F1 (~0.66) as a model metric | the champion was tuned on those rows (D73) | the **test** numbers |
| "p99 under 2 s" / "real-time" without a number | no configuration met it (D20) | "p50 2.2 s, p99 10.3 s on one laptop" |
| "scales to X msgs/s on AWS" | cloud ladder (M09) is TBD (not measured) | the laptop figure, labelled as such |

## 1. Four XYZ bullets

Form: *Accomplished [X] as measured by [Y] by doing [Z].* Each ends with its source.

**(a) Model + business metric** — *final form is blocked, see below.*

> Built an XGBoost laundering detector on 1.0M held-out transactions that reaches **F1 0.631 / PR-AUC 0.654** (vs F1 0.038 for a tuned rules baseline; paired-bootstrap ΔF1 **+0.593**, 95% CI [+0.571, +0.614]), with per-bank thresholds set on validation only and the test split read once per model family, logged by git SHA.
> `results/M02/hi_small/metrics.json`, `train.json` (`test_rows_read = 0`), `test_access_log.txt`

Target form once the matched-recall run exists (fill **only** from `results/M02/hi_small/matched_recall.json`):

> At the rules baseline's recall, the model needs **TBD (not measured)** false positives vs the baseline's 218, a **TBD (not measured)%** reduction, and **TBD (not measured)** alerts/day vs 23.

Honest framing for the reduction: it is measured at the **baseline's recall (2.2%)**, an operating point nobody would deploy. At the model's own F1-optimal point it raises **more** alerts than the rules (700 FP vs 218) while catching ~29× the laundering. Say "at matched recall" in the bullet. **[Certain]**

**(b) Streaming rigor**

> Verified a Flink streaming feature job reproduces the Spark batch features **bit-for-bit on 100.0% of 5,078,345 rows** (0 missing, extra or duplicate) and delivers **exactly-once across 5/5 TaskManager kill-and-restart runs** (the at-least-once contrast run duplicated 75,593 records), by writing the feature spec once and testing both engines against shared golden vectors.
> `results/M04/hi_small/parity.json`, `restart.json`, `restart_alo_rerun.json`

Add if space allows: "sustained ~4,000 msgs/s end to end on one laptop with flat consumer lag." (`local_bench.json`) **[Certain]**

**(c) Validated LLM agent**

> Shipped a Claude case-draft agent whose citations are checked by a deterministic validator: on 200 test-period cases, ungrounded citations in the raw first draft were **29.5% (Haiku), 3.0% (Sonnet), 6.7% (Opus)** and **0 after the validator**, at **$12.86 per 1,000 cases** for the chosen `sonnet_only` policy (batch rates; total eval spend $6.39).
> `results/M06/hi_small/agent_eval.json`, D66

Say in the interview, unprompted: the pattern label is unreliable (Sonnet 35.8% macro accuracy on well-covered cases), the UI shows it as a low-confidence suggestion, and 0 ungrounded citations is by construction of the validator, not a claim that the reasoning is correct. **[Certain]**

**(d) MLOps rigor**

> Enforced per-bank data isolation with Postgres row-level security (**20/20 negative controls caught**, 32/32 checks), and built a noise-aware promotion gate after measuring that retraining noise (**σ 0.0119 PR-AUC over 10 seeds**) was **~6× the gate's 0.002 tolerance**, by averaging five seeds and reporting a no-change retrain that fails the F1 check instead of hiding it.
> `results/M07/hi_small/isolation.json`, `retrain_noise.json`, D69, D73

**[Unclear]** whether a recruiter reads (d) as strength or as "your gate doesn't work". The honest version is that the gate is documented as not self-consistent (D73); keep the story ready (below).

### Role tailoring **[Likely]**
SDE: lead (b) then (d). AI/ML: (a) then (c) then (d). FDE: (c), (b), then the isolation half of (d). Use 4 bullets in all cases; do not add a fifth.

## 2. Three STAR stories

### S1 — Separating a clean test number from a tuned gate set

- **Situation.** The retrain promotion gate graded challengers on the M1 validation split. Later analysis (D73) showed the champion's thresholds and tree count had been tuned on those same rows, and that seed-to-seed noise exceeded the gate's tolerance, so gate-set F1 (~0.66) was optimistic and not citable.
- **Task.** Decide which model number could be defended in public, and prove the claim from files, not memory.
- **Action.** Traced both splits. `train.json` records `selection.test_rows_read = 0`, with the champion chosen by median seed on val PR-AUC and early stopping from val; `thresholds.json` has `tuned_on: val`, loaded (not re-optimised) by the evaluator; `test_access_log.txt` shows the v3 test evaluation logged once at the same SHA as `metrics.json`. Then I flagged the one metric the test results could not answer (FP reduction at matched recall: the PR curve existed only as an image) and added the arrays to the single gated test read instead of opening a new reader.
- **Result.** Test F1 **0.631**, PR-AUC **0.654**, ΔF1 +0.593 over rules (CI [+0.571, +0.614]); a conservative slice without sparse tail days at F1 **0.488**; gate-set F1 explicitly excluded from every claim. The cross-currency generator artifact was checked: dropping it **raised** validation PR-AUC by +0.0073.
- **Do not overclaim. [Certain]** The test number was clean from M02. The contamination finding did not "fix" it; it stopped a wrong number (gate-set F1) from being quoted. Narrate it as "I separated the two splits and refused to cite the contaminated one", not "I found leakage and re-ran".
- **Gap.** The test split was read for v1 and v3 finals and later for the agent eval and retrain inputs (all logged). Say "once per model family, logged", not "once".

### S2 — Exactly-once vs at-least-once: what the latency actually bought

- **Situation.** The Flink feature job ran in exactly-once (EOS) mode; the target was p99 ≤ 2 s end to end on one laptop.
- **Task.** Quantify the cost of EOS vs at-least-once (ALO) and find where the tail latency came from.
- **Action.** Built a latency matrix (EOS at 1, 5, 10 s checkpoints, ALO at 5 s; 1,080,000 messages per cold cell at 3,600 msgs/s) and a kill-and-restart harness (5 EOS runs plus ALO reruns).
- **Result.** At a matched 5 s checkpoint EOS costs **+3.04 s of median** over ALO (4.54 s vs 1.50 s) because EOS output becomes visible only when a checkpoint commits; EOS at a 1 s checkpoint is 2.20 s. EOS passed **5/5** restarts with zero loss or duplicates; ALO duplicated **75,593** records. The p99 tail (about 10-13 s) sat in the **windowing stage**, flat across modes and checkpoint intervals, so it was not the delivery mode. **No configuration met p99 ≤ 2 s**; I reported that as a finding (D20) rather than moving the target.
- **Caveats to volunteer. [Certain]** p99 comes from 183 alerts per cell, a thin tail; one laptop, cold start; only one ALO cell was run, so there is no ALO-at-1 s comparison (TBD (not measured)); cloud scale (M09) is not measured.

### S3 — A promotion gate whose noise exceeded its tolerance

- **Situation.** The retrain loop promoted a challenger only if it passed five non-inferiority checks (PR-AUC tolerance 0.002, F1 tolerance 0.005).
- **Task.** Make sure a gate rejection or pass meant something.
- **Action.** Retrained the champion recipe over 10 seeds changing only the seed, and ran a **no-change control** (a retrain that adds no new data) through the gate. Changed gate rule 2 to the mean of five seeds (D71/D73).
- **Result.** Gate-set noise: PR-AUC σ **0.0119** (0.591-0.627), F1 σ **0.0121** (0.628-0.670), i.e. **~6× and ~2.4×** the tolerances. The no-change control **failed the F1 check** (margin −0.0129) while passing PR-AUC (+0.00015). Both the loop's challenger (v11) and a deliberately degraded one (v12) were rejected. Conclusion recorded in D73: a rejection is not evidence the new model is worse, the gate is not self-consistent, and it was tuned on its own gate set.
- **Do not overclaim. [Certain]** The gate is a *measured, documented limitation*, not a solved problem. A pass means "not worse beyond tolerance", never "improved". Fixing it (a larger or fresh gate set, or tolerances above the noise) is open work; say so.

## 3. What is not grounded yet (flags)

1. **Bullet (a)'s business metric:** TBD (not measured). `make eval DS=hi_small FINAL=1` stops at the provenance gate (D68) on commit `fddc83a` until the repo owner reviews and accepts it. After that, one run writes `results/M02/hi_small/matched_recall.json`; then fill the three TBDs above and §2 of `resume_numbers.md`.
2. **`make demo` / `make results` are stubs (M11).** The README states that no one-command reproduction exists and that clean-clone reproduction is untested.
3. **Unmeasured:** cloud/EKS throughput ladder (M09); Opus and per-policy agent latency; a test-split cross-currency ablation (only validation); an ALO 1 s latency cell.
4. **Open question for you [Unclear]:** target roles are not fixed. The M09 cloud run mainly strengthens SDE/FDE; a thin analyst UI mainly strengthens FDE/product-facing roles. Neither helps bullet (a).
