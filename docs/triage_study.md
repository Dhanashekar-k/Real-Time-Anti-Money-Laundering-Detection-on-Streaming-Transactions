# Triage study (T9, T8b): does the assisted screen save an analyst time?

Written and committed **before any real session** (M10 §2, D87 g). `results/M10/triage_summary.json`
records the SHA of the commit that last changed this file and refuses to say "before" if a real
study event is older than that commit. Nothing below is a result. Numbers come only from
`make triage-export` and `make triage-summary`.

**What this study can say.** With 3 to 5 volunteers and 40 cases it can describe what happened:
medians, counts, how often a draft was kept. It cannot show an effect, and it reports no p-values
and no confidence intervals. Every figure carries its n.

## 1. Participants and consent
- 3 to 5 people (classmates or friends), about 30 minutes each, one at a time on the owner's
  laptop. Reviewers are `R1` to `R5`; the link between a person and a number is not written down
  anywhere in the repo and no personal data is recorded.
- **Verbal consent**, read out before the session:
  > "This is a short study of an anti-money-laundering review tool. You will look at 22 made-up
  > account cases and decide for each whether to escalate or dismiss it. The data is synthetic,
  > none of it is a real person. I record which case you opened, how long you took and what you
  > decided, under a code (R1, R2 ...), not your name. It is not a test of you; I am testing the
  > tool. You can stop at any time and ask me to delete your answers. Is that all right?"
- If someone says no or stops, their rows are removed with `make study-reset R=Rn` and the
  session is not counted. If fewer than 3 people take part, report T10 only and label T9 "not run".

## 2. Cases
`make study-seed` builds the study database `aml_m10_study` from the M06 case database
`aml_m06_hi_small` (read only). The rule below was written before the selection ran, and it reads
no outcome of any draft (whether a draft's pattern label was right is never looked at).

**Selection rule (`eval/m10_study.py`, version `m10-study-v1`).**
1. Candidates are the 200 cases of the M06 test-period evaluation sample
   (`results/M06/hi_small/agent_eval_sample.json`), because only those have a saved model reply.
   Nothing is sent to a model for the study unless the fallback in 6 is needed.
2. A candidate must have: a case day of 2022-09-09 or later (fully in the test period), not in the
   sparse tail (`tail` false in `case_truth.json`), kind `clean` (every alerted transaction
   carries one laundering pattern type) or `false_positive` (none does), and evidence stored.
3. **Draft rule (production policy).** The draft is the saved reply of the production policy
   `sonnet_only` (`config/agent.yaml`, D66): the first Sonnet reply; if the validator rejects it,
   the saved Sonnet retry. The reply is re-read and re-validated with today's validator and today's
   evidence, and it must produce the same request as the saved one. The candidate is eligible only
   if the final draft **passes**. (The M10 plan text says "cascade"; the cascade was dropped in D66.
   The replies for it are saved too, so the owner can switch the one constant `POLICY` and re-run.)
4. **Excluded:** cases whose truth was printed in an earlier session: case 12 (the D72 loop), and
   case 1 (its truth entry was printed while this study was built; it is outside rule 2 anyway).
5. **Order.** Candidates are ranked by `sha256("m10-study-v1:" + case_id)`, ascending.
   - 20 laundering cases: round robin over the 8 pattern types in alphabetical order (BIPARTITE,
     CYCLE, FAN_IN, FAN_OUT, GATHER_SCATTER, RANDOM, SCATTER_GATHER, STACK), taking each type's
     lowest-ranked eligible case, until there are 20 (a type that runs out is skipped).
   - 20 false positives: the 20 lowest-ranked eligible ones.
   - **Practice:** the next-ranked laundering case in that round robin and the 21st false positive,
     so they are outside the pool of 40.
6. **Fallback, only if fewer than 20 validator-passed false positives exist:** draft more test-period
   false positives with the production policy, in the same hash order, capped at $0.50 in total,
   recorded in `results/M10/study_setup.json`. (Not expected: 49 false positives are candidates.)
7. Evidence coverage is **not** a criterion. Some laundering cases have evidence that shows little of
   their pattern (the M06 "unreadable" band, a quarter of the sample); they stay in, so the study
   is not tilted toward easy cases. It also means accuracy has a ceiling below 100% in either mode.

The ground truth lives in `study_truth`, which the API's database role cannot read. A reviewer
never sees a label, a pattern name from truth, the case kind or the source case id.

## 3. Design
- Each reviewer decides 22 cases: **2 practice** (positions 1 and 2, one baseline and one assisted,
  excluded from every result) and **20 study cases**, 10 in `baseline` and 10 in `assisted`.
- `baseline`: alert metadata (score, threshold, times, subject) and the evidence table.
  `assisted`: also the graph, the model's draft (a low-confidence suggestion, D66) and the top SHAP
  features. **The server enforces it**: the case a reviewer gets back from the API is already
  without a draft, graph nodes and SHAP in baseline, whatever the URL says (`?mode=` is a request,
  the assignment is the answer).
- The pool is cut into four balanced quarters Q1 to Q4 of 10 cases (5 laundering, 5 false positives
  each, patterns spread). Each reviewer does two quarters, one per mode, in blocks of 10:

| reviewer | first block | second block | order |
|---|---|---|---|
| R1 | baseline Q1 | assisted Q2 | baseline first (odd) |
| R2 | assisted Q4 | baseline Q3 | assisted first (even) |
| R3 | baseline Q2 | assisted Q1 | baseline first |
| R4 | assisted Q3 | baseline Q4 | assisted first |
| R5 | baseline Q1 | assisted Q4 | baseline first |

  With **4 reviewers** every case is seen exactly twice, once per mode, and order is balanced 2 and
  2. With **5** Q1 (baseline) and Q4 (assisted) are seen a third time and baseline-first reviewers
  are 3 against 2. With **3** (R1 to R3), Q1 and Q2 are seen in both modes, Q3 only in baseline
  and Q4 only in assisted (R2 alone), and order is 2 against 1. The generator prints these facts.
  Within a block the order of cases is fixed by a hash of (reviewer, case), so it is not sorted by
  quarter or kind. Each reviewer works on their **own copy** of their cases (their tenant), so
  nobody's decision blocks another's, and a reviewer sees only their own 22.
- Mode is a within-person factor but cases are reused across people: a case's difficulty is
  shared by the two modes only across reviewers. This is why the report is descriptive.

## 4. Training (5 minutes, script)
Use practice case 1 (baseline) and 2 (assisted); say it all out loud and let them click.
1. "You are an analyst. The system flagged an account's transfer as possibly money laundering. Your
   job: **escalate** it for investigation, or **dismiss** it as legitimate. You pick one and a reason."
2. "Typical laundering shapes: *fan-out* (one account sends to many), *fan-in* (many send to one),
   *cycle* (money returns to where it started), *gather-scatter* and *scatter-gather* (collect then
   spread, or the reverse), *stack* (layers of intermediaries), *bipartite* (a group of senders
   pays a group of receivers), *random* (no clean shape). Most flagged cases are false alarms."
3. Screen 1 (baseline): "This is the alert and the transactions around the account. Accounts are
   shown as ACCT-n. Click a column to sort. Press **j/k** in the list, **Enter** to open."
4. Screen 2 (assisted): "Here you also get a graph, a summary written by a model and the model's
   top reasons. **The model's pattern label is often wrong; treat it as a suggestion.** The
   summary text is yours to edit before you submit."
5. "Choose escalate or dismiss, choose a reason, press Submit. You cannot change it afterwards. Work
   at a normal pace; there is no time limit and no timer on screen. Ask me nothing about a case
   during the session; ask about the tool any time."
6. Do not tell them how many are laundering, and do not say which mode is better.

## 5. Measures
| measure | definition | source |
|---|---|---|
| time per case | `decisions.decided_at` minus the reviewer's latest `view_start` on that case, both stamped by the database | `study_events`, `decisions` |
| accuracy | escalate on a laundering case, or dismiss on a false positive | decision against `study_truth` (export only) |
| draft kept (assisted) | `edit_distance_ratio` is 0 or at most 0.10 (normalized Levenshtein of the submitted narrative against the draft's summary and rationale) | `decisions` |
| Likert (1 to 5, after the last case) | "I trusted the summary", "The graph helped", "I'd use this" | `study_likert` |

Practice cases are in the export (marked) and left out of every figure.

## 6. Analysis (descriptive only)
`make triage-summary` writes `results/M10/triage_summary.json`: the number of reviewers, cases and
decisions (n); the **median** time per mode for each reviewer and pooled over all decisions;
accuracy per mode as k of n; the assisted draft-kept rate (k of n); the Likert answers as counts;
the protocol commit SHA and whether it predates every real event. No test statistics, no
p-values, no intervals. A difference in medians is reported as a difference in medians.

**Known limits, stated before the data:** n of 3 to 5 people; reviewers are friends, not analysts;
no real alert pressure; the draft's pattern label is unreliable (D66); the evidence is aliased
(ACCT-n), as the model saw it; some laundering cases show little of their pattern (about a quarter of the sample);
learning across the 20 cases is only partly balanced by block order; one operator ran every
session; nothing here supports "saves time" as a claim about analysts in general.

## 7. One-page session checklist (for the owner)
**Before (once):** `make up`. The database `aml_m10_study` is already built for R1 to R5 (copies
for all five; use R1 to R3, R4 or R5 as people turn up). To rebuild it: `make study-seed R=5
RECREATE=1` (refuses if it holds decisions). Check: `make api DB=aml_m10_study` answers
`curl -s localhost:8000/healthz` with `"study": true`.
**Before each person:** `make study-reset R=Rn` (clears Rn's decisions and events, so a rehearsal
or a restart is clean). Start `make api DB=aml_m10_study` and `make ui`. Browser at
`http://localhost:5173/`, a fresh window. Do not open another reviewer's copy first.
1. Read the consent paragraph. If no: stop.
2. Give the 5-minute training (section 4) on the two practice cases.
3. They type their code (`Rn`) once on the start screen. The bank field can stay as it is.
4. Say: "22 cases, two practice first. Work at your own pace." Sit out of view of the screen.
5. Do not help with a case, do not react to decisions, do not say how they are doing.
   Tell them once (Amendment 1): "Use **Next case** when you are done; please don't reload the page
   or go back to the queue in the middle of a case." The case page repeats it in one line.
6. At the end the three Likert questions appear; wait until the thank-you screen.
7. Say nothing about correctness. If asked: "After all sessions."
**After each person:** `make triage-export` (writes `results/M10/triage_raw.csv`, anonymized; since
Amendment 1 it also has `n_view_starts` and `seconds_from_first_view`). If you saw someone reload or
go back to the queue mid-case, note which case and when; the export counts those re-opens anyway.
**After the last:** `make triage-summary`, commit `results/M10/` (raw CSV and summary), then and
only then may you look at who got what right.
**If something breaks mid-session:** note the time, `make study-reset R=Rn`, start that person over
(fresh cases are not an option: they have seen them) or drop the session, and say so in the report.
**Never:** edit `aml_m10_study` by hand, run a rehearsal under a real code without resetting, or
put dry-run numbers in `results/M10/` (the dry run uses `R0-dryrun` in a throwaway copy).

## 8. Amendment 1 (2026-12-04): timing rule caveat, written before any real session
Found in the UI pilot, before any real session. The rule in section 5 (time per case = `decided_at`
minus the reviewer's **latest** `view_start` on that case) is kept as the **primary** rule, unchanged.
Its weakness: every time a case page is opened, a `view_start` is stored, so a page reload or a
return from the queue to the case restarts that case's clock and makes its time **shorter** than the
time the person spent on the case. Before this amendment nothing recorded how often that happened.

- **Primary rule (unchanged):** `seconds` = `decided_at` minus the latest `view_start`.
- **Secondary rule (added):** `seconds_from_first_view` = `decided_at` minus the **first**
  `view_start` on that case. It includes any time the person spent away from the case page between
  two opens, so it can be too long. Neither rule is the "true" time; they bracket it.
- **Added to the export** (`triage_raw.csv`): `n_view_starts` (how many times the case page was
  opened before the decision) and `seconds_from_first_view`.
- **Added to the summary** (`triage_summary.json`, key `timing`): per mode, how many study decisions
  had `n_view_starts` above 1 (k of n), and the pooled median seconds under both rules. Nothing else
  in the analysis changes; it stays descriptive, no test statistic. A reader should treat a median
  difference as less trustworthy the more decisions were re-opened.
- **Reviewer instruction (added to the training and to the case page, study mode only):** "Please use
  *Next case*; don't reload or go back to the queue mid-case." The case page shows this as one line
  and the operator says it once at the start of the session (checklist step 5). Practice cases are
  not exempt from the instruction but stay out of every figure.
- **Records:** `make triage-summary` records the SHA of this amendment next to the original protocol
  commit (`4c45bce`), under `protocol` in `triage_summary.json`.
- Nothing about the cases, the design, the consent text or the other measures changes.
