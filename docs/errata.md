# Errata (P2-B00)

Corrections to published V1 wording and comparisons, found while building the claims ledger
([`CLAIMS.md`](CLAIMS.md)) at `v1-final` (`18d78f3`). Nothing in a result file under `results/` is wrong: every
recomputation from raw counts matched the stored value. The errors are in what is printed next to the numbers, or in
what a number is compared with. The generated pages (`docs/results.md`, the README headline block) are not edited
here; the wording changes are proposed in `planning/v2/readme_wording_proposal.md`.

Each entry says what was published, what is true, which file shows it, and what to change. Entries are numbered
E1 upward and are not renumbered.

---

## E1. The baseline comparison uses a different tail convention from the published numbers

**Published** ([`published_baselines.md`](published_baselines.md), "How our model compares"): "On the tail-free test
split (the fair comparison; our tail-inclusive numbers are inflated), our minority-class F1 is 48.77% (HI-Small) and
61.51% (HI-Medium)", set beside the published F1 of GFP + XGBoost (63.23 / 65.70), Multi-PNA+EU (68.16 / 66.48) and
the others.

**What is wrong.** Our tail-free number (the test split without its sparse final days, a generator artifact, D36)
was compared with published numbers that, per the P2-B00 packet, were measured on the whole test split, tail
included. The two sides do not use one convention. The packet states this; this batch did not re-read the two
papers, and the same file records that "I did not find a sentence in either paper saying how the decision
threshold for the reported F1 was chosen". Whether the published splits contain any sparse tail is not stated in the
text that was checked either. **Owner to verify against the papers before the sentence is rewritten.**

**What the file says under each convention** (all figures from `published_baselines.md`, which reads
`results/M02/hi_small/metrics.json` and `results/M02/hi_medium/metrics.json`):

| | Ours, tail-free | Ours, all-test (includes the sparse tail) | Published, same dataset |
|---|---|---|---|
| HI-Small F1 | 48.77% | 63.09% | GFP+LightGBM 62.86, GFP+XGBoost 63.23, Multi-PNA+EU 68.16, best 75.81 |
| HI-Medium F1 | 61.51% | 73.72% | GFP+LightGBM 59.48, GFP+XGBoost 65.70, Multi-PNA+EU 66.48, best 78.26 |

Which side of a published baseline we fall on changes with the convention: on HI-Small the tail-free number is below
every GFP baseline and the all-test number sits between GFP+LightGBM and GFP+XGBoost. Neither convention is endorsed
here: the all-test numbers are inflated by an artifact (D36), and the tail-free numbers are not like-for-like.
Thresholds are also chosen differently (ours: per-bank F1-optimal on validation; the papers': not stated), and the
splits differ (the file lists 60/20/20 for Egressy et al. and 64/19/17, 61/17/22 for MEGA-GNN; `docs/results.md` calls
the comparison "not like-for-like (different split, threshold rule and metric definition)").

**Change.** State both rows and the convention in the same sentence, as above, and drop "the fair comparison" until the
papers' convention is checked. The earlier sentence, "Our all-test F1-optimal numbers (63.09%, 73.72%) ... must not
be read as beating these baselines", stays true.

Why it matters: a reader who sees 48.77% below 63.23% concludes the model is far behind the published gradient-boosting
baseline; on HI-Small the all-test number is within 0.14 points of it (63.09 against 63.23).

## E2. `docs/results.md` row "Illicit F1, HI-Small test" prints an all-test value under a tail-free rule

**Published:** "F1 0.631 (PR-AUC 0.654, recall 0.640, precision 0.622) vs rules R5 F1 0.038; paired-bootstrap ΔF1
+0.593, 95% CI [+0.571, +0.614]". The page's own rule (its first paragraph): "Test numbers are for the laundering
class on the held-out test split without its sparse final days ... an all-test number is labelled as such."

**True** ([`results/M02/hi_small/metrics.json`](../results/M02/hi_small/metrics.json)): those figures are the
**all-test** slice (1,015,882 rows; TP 1,151, FP 700, FN 647). The tail-free slice (1,014,774 rows; TP 586, FP 674,
FN 557) gives F1 **0.488** (precision 0.465, recall 0.513, PR-AUC 0.502) and ΔF1 **+0.443**, 95% CI [+0.413, +0.470].
`tools/render_results.py` reads `at_f1_optimal_threshold.all_test` for this row. The README's models table already
prints the tail-free 0.488, so the README and `docs/results.md` disagree about the same model.

**Change:** label the row "all-test, includes the sparse final days, D36" and show the tail-free values next to it.

## E3. "At the rules' alert volume" (HI-Small) prints an all-test slice with a test-matched threshold, both unlabelled

**Published:** "at the rules' alert volume (~23/day): model 249 TP / 7 FP of 256 alerts vs rules 39 TP / 218 FP of 257;
6.4x the laundering caught, 97% fewer FPs".

**True** ([`matched_recall.json`](../results/M02/hi_small/matched_recall.json), `slices.all_test.at_matched_alerts`): the
slice is all-test, and the threshold (0.99981) was set on the test rows by matching the rules' alert count. The
row's note says the second; the first is not said. Recomputed: 249 / 39 = 6.385; 1 − 7/218 = 96.8%. The numbers are
right; the same disclosure as the HI-Large row (E5) is needed.

## E4. The validation-chosen row is all-test, unlabelled, and called "secondary" where the file says "primary"

**Published:** "At the rules' validation recall (secondary): threshold chosen on validation: 128 of 128 model alerts are
laundering, recall 7.12% vs rules 2.17% ... SECONDARY, leakage-free."

**True** (`matched_recall.json`, `primary_validation_matched`): the file labels this block "PRIMARY, leakage-free". Its
figures are the all-test slice (n_positive 1,798). The tail-free slice in the same block is 53 of 53 alerts, recall
4.64% against the rules' 2.71% (n_positive 1,143). Recomputed recalls match (128/1,798 = 7.12%; 39/1,798 = 2.17%).
The model's scores tie at 1.0 (128 test scores), so the comparison is not at equal recall; the row says so.

**Change:** label "(all-test)", add the tail-free slice, and say which block is the leakage-free one.

## E5. The 7.1× / 97% headline uses a threshold set with test labels

**Published** (README headline row and `docs/results.md`, HI-Large): "At the rules' alert volume (8,579 alerts on
those rows): 7.1× the laundering caught (8,389 vs 1,184) and 97% fewer false positives (190 vs 7,395)".

**True** (`results/M13/hi_large/cross_eval.json`, `T.test_without_tail.at_rules_alert_volume`): the file labels it
"threshold set on these rows by matching R5's alert count (comparison only)". Recomputed: 8,389 / 1,184 = 7.085;
1 − 190/7,395 = 97.4%. The README footnote discloses the test matching; the headline row does not, and the baseline
is the author's own rules R5 (F1 0.043), not a published system. The leakage-free figures already exist
(`primary_validation_matched` for HI-Small; the frozen-threshold F1 0.587 on HI-Large). A fresh validation-matched
re-score on the tuned model needs data under `data/` and is the owner's run (`tools/rescore_validation_threshold.py`,
no result yet).

## E6. Result files written from a dirty working tree

Three result files that back public rows record `git_dirty = true` for the run that wrote them:
`results/M14/eks_session.json` (9122ebc5ad), `results/M14/eks_throughput.json` (9122ebc5ad) and
`results/M08/drift_experiment.json` (c15fde4c3b); `results/M08/run_1/reconcile.json` also does. The measurements are
the recorded ones, but the SHA does not reproduce the code that ran. No number changes.

## E7. Not an error in a number, but a published explanation that the audit contradicts

`docs/decisions.md` (D20) says the latency tail's "cause [is] not established here, and NOT the configured 2-minute
out-of-orderness bound". A model with no fitted parameter built from the watermark rule (a leg released when a record
three minutes later is read) predicts the measured tail within about 0–12%
(`planning/v2/evidence/h1_watermark_wait_model.out.json`, from `V1_EVIDENCE_AUDIT.md` F1). That evidence is a
derivation from the code and one replayed file, not a stored `results/` measurement, and per-alert latencies were
not stored, so percentiles, not pairs, were compared. Treat D20's sentence as superseded in the audit's reading,
and re-measure in P2-B01 / P2-B03 before correcting the decision log.

---

## Checked and found consistent

For the record: parity (5,078,345 rows, 100.0%), the 5/5 restart runs, the 20/20 fault runs, the isolation counts
(32/32, 20/20), the Bank C config-only diff (4 config, 0 code), the grounding rates (6/200; 0 of 10,700), the F1 values
on HI-Large and HI-Medium (recomputed from TP/FP/FN) and the gate and seed-noise margins all recompute from their
files to the stored values. The one recomputation that first looked like a difference (the connector throughput
rate from rounded seconds) is a rounding artifact of 0.003%, within the tolerance the tool uses.
