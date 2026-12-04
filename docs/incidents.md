# Incidents: bugs found while building and measuring M08

Three real bugs, in the order they were found. Each one: what showed, how it was detected, the
cause, the fix, and the test that now guards it. Numbers are quoted from the files named; where a
cause is a reading of the data rather than something tested, it says so. Longer reasoning is in
`decisions.md` (D86 and its updates, D29).

None of the three was caught by a dashboard panel alone: each was caught by comparing two numbers
that should have been equal (scored against replayed, score rows against feature rows, the
unshifted check against its own training days). The panels show the quantities; the check is the
comparison.

## 1. The chaos run lost the end of the stream (idle-channel watermark)

**Symptom.** The first dry run of the chaos harness (`make chaos RUNS=1`): the golden run, with no
faults, scored 963,777 of the 964,739 messages the replayer had sent. The 962 missing tx_ids were
exactly the last contiguous ones (3,247,959 to 3,248,920). Nothing was in `tx.dlq` or `tx.late`,
and the Flink job ended FINISHED. The same run ended with 478 alerts against the golden run's 479;
that difference was not reproduced afterwards and its cause is **unknown**.

**How detected.** By the reconciliation evidence of the dry run: scored tx_ids and records of
`tx.scores` against the replayer's message count (`results/M08/golden/expected.json`,
`n_scores`; `reconcile.json` `evidence.distinct_scored_tx_ids`). Not by a panel: the Pipeline
dashboard shows throughput and lag, and a stream that simply stops early looks like a stream that
finished.

**Root cause.** Two operators (`account-features`, `join-halves`) hold the last ~2 event-minutes
until a watermark passes them, and `flink stop --drain` sends a final MAX watermark to release
them. With the job's real-time source idleness (10 s of wall clock) the source is marked IDLE once
the replay ends, and an operator ignores a watermark that arrives on an idle channel, so the MAX
watermark never reached them. Probe on the 482,650 messages of 2022-09-05: idleness 10 s gave
481,696 records (954 missing; `read_uncommitted` showed no more, so it was not an aborted
transaction), idleness 0 gave 482,650 and none in `tx.late`.

**Fix.** The chaos, golden and drift runs use source idleness 0 (`ops/chaos_session.py:
IDLENESS_MS`); the golden run records it and a fault run refuses a golden run of another
idleness. A second, separate fix: `flink stop --drain` of a multi-day job outlasted the CLI's
default 60 s `client.timeout`, so `ops/flink_job.py` passes `-Dclient.timeout=1800s`. Regenerated
golden: 964,739 scores for 964,739 messages. **Not fixed:** the job's own default (10 s) still
loses the last ~2 event-minutes when a real-time job is stopped with `--drain` while idle; that is
in a partly human-owned file and is left to the owner.

**Tests.** `tests/unit/test_fault_injection.py::test_the_harness_runs_flink_without_source_idleness`
and `::test_the_golden_run_must_match_model_speed_slice_idleness_and_inference_threads` pin the
configuration; `tests/unit/test_flink_job_ops.py` pins the drain timeout. The loss itself needs
the real pipeline to reproduce, so no unit test does: the guard is `compare()`, which now counts a
tx_id the golden run scored and the fault run never did as a score mismatch
(`tests/unit/test_reconcile.py::test_a_score_on_only_one_side_is_a_mismatch`), so a lost tail fails
a run instead of passing unless it held an alert.

## 2. The drift monitor's days were missing their late scores (25 event-hours of lateness)

**Symptom.** In the induced-shift run, bank A on 2022-09-10 had 96,780 score rows against 112,799
feature rows (`results/M08/drift_old_day_close/shift_f3/2022-09-10.json`); the unshifted run had
112,799 against 112,799 on that day but was short on others (09-09: 353,762 feature rows, 340,498
score rows). Day files under-counted their scores, by up to 14 % on one bank-day (96,780 of 112,799).

**How detected.** By reading the day files: `rows_scores` against `rows_features` per bank-day, and
the `late_after_close_so_far` counter in the same file (124,334 records dropped by the last day of that run). No panel: the
drift dashboard plots PSI and the alert rate, not row counts.

**Root cause, in two steps; the first guess was wrong.** The monitor closed a day when the largest
event time it had seen passed the day's end plus 10 event-minutes, and a record for a closed day
was dropped as late. Step one, tried and not enough: that "largest event time over all
partitions" runs ahead of a lagging partition at a fast replay, so a per-partition watermark (the
minimum over partitions) was built. It still left bank A 09-10 at 100,403 against 112,799. Step
two, found by recording it: **a record arrives up to 25.2 event-hours behind its own partition's
watermark** (`max_lateness_ms_so_far`: 90,720,000 ms, scores, the x10 run; 20.7 to 25.2 h across the
four runs). That is the replay speed (1,500x) times the pipeline's lag, plus the drain's flush of the
last day's buffered legs after the sparse 2022-09-11 tail had already moved the watermark. A
fixed 10-minute grace cannot cover it, and a grace "independent of replay speed" has to be set
above what the run measures.

**Fix.** `services/drift/monitor.py`: a per-partition watermark (minimum over partitions and
topics, none until every partition has delivered), the lateness recorded in every day file, and
`end_of_input()` (SIGUSR1 once the monitor has read every committed record: every day before the
last record's day is complete). The harness runs the monitor with a 48 event-hour grace, above
the 25.2 h measured; every run writes `day_files.no_record_dropped`. Result: in all four runs of the
re-run, score rows equal feature rows on every bank-day and 0 records were dropped. The service's
own default grace stays 10 minutes (in real time, lateness is seconds).

**Tests.** `tests/unit/test_drift.py`:
`test_a_partition_running_ahead_does_not_close_a_day_a_slow_one_still_holds`,
`test_no_watermark_until_every_partition_of_a_topic_has_delivered`,
`test_the_lateness_behind_a_partitions_own_watermark_is_recorded`,
`test_end_of_input_completes_every_day_but_the_last`.

## 3. The alert-rate rule fired on days the model was trained on

**Symptom.** The unshifted false-alarm check (the manual's step 1: nothing may fire on unshifted
data) failed on one rule only. The alert-rate rule (alerts per 1,000 transactions outside +-50 %
of the validation rate) fired on 4 of 4 judged bank-days, at 1.54x to 3.13x the baseline
(`results/M08/drift_with_rate_rule/false_alarm.json`). The score-PSI and 3-feature rules were
quiet.

**How detected.** By the false-alarm summary (`judged_bank_days_firing_by_rule`), and then by
looking at days that were not judged: the same rule was outside its band on the training-window
days 09-03 and 09-04 (1.77x to 2.21x). The drift dashboard's "Alert rate per 1k transactions vs
baseline" panel draws the same gauge and band, so the same excursions are visible there.

**Root cause (a reading of the numbers, not tested).** The rate follows the day's volume and
laundering prevalence, not the distribution: the lake holds a nearly constant number of laundering
transactions per day while the volume swings between 207k and 1.1M rows, so a low-volume day has
a high alert rate against a baseline taken from another volume. A rule that fires on the model's
own training days cannot be a drift rule.

**Fix.** Demoted to a gauge (D86 update 2): still computed, written to the day file
(`alerts_per_1k`, `alerts_rate_outside_band`) and exported as `alerts_per_1k_tx{bank}`, but it fires
no drift alert and is not part of the false-alarm gate; its Grafana rule is deleted. The drift alert
is score PSI > 0.25 or >= 3 retained features > 0.25. Re-run on complete day files: 0 of 4 judged
bank-days fire on either rule (max score PSI 0.166, max retained-feature PSI 0.288). Two earlier
fixes to the same check are separate: 44 features that ramp or are monotonic in time were scoped out
of the rules (`config/drift_rule_exclusions.yaml`), and a bank-day with fewer than 10,000 records
is not judged.

**Tests.** `tests/unit/test_drift.py::test_the_alert_rate_is_not_a_drift_rule` (any ratio, no
reason) and `::test_the_alert_rate_is_flagged_outside_its_reference_band_only_for_information`;
`tests/unit/test_dashboard.py::test_the_grafana_drift_rules_carry_the_two_drift_conditions_and_not_the_rate`.
