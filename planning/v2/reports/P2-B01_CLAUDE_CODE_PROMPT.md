# P2-B01 — Claude Code prompt (run in ~/code/stream-aml, on branch v2)

Prep: planning/v2/B01_DRIFT_CHECK.md. Two packet corrections baked in below (field location; schema-compat check method). Gate J1.

## Prompt to paste (CODE-BUILD HALF — stops at the owner boundary)

You are implementing batch P2-B01 ("Per-record latency model and record accounting, local") of stream-aml, on branch `v2`. Read `CLAUDE.md` and obey every hard rule: tests first for schema/parity/reconcile work; numbers only from scripts under `results/`; never open `data/`; never read `.env`/`~/.aws`/`~/.kaggle`; never set/export `ANTHROPIC_API_KEY`; never edit `config/provenance_accepted.yaml`; never push; no model calls; no cloud. **Code marked `OWNER: human` is NOT yours to write** — scaffold signature + docstring + `raise NotImplementedError("owner")` + expected-fail tests, nothing more.

MILESTONE BATCH: implement the subtasks below in order, cheap checks as you go, commit after each green subtask. This session builds the CODE HALF and then STOPS at the owner boundary (do NOT start any measurement run, do NOT implement owner bodies).

Two corrections to the stale packet (confirmed against current code — follow these, not the packet text):
- **Correction 1 (field location):** `scored_ts_ms` and the other stamps are written in `services/scorer/core.py:score_batch`, while `services/scorer/service.py:run_once` is the consumer loop. So capture the receive time in `service.py` at the `for m in consumer.consume(...)` loop and thread it into `core.score_batch(...)`, which writes `scorer_recv_ts_ms` alongside the existing stamps. Both files change; both are allowed.
- **Correction 2 (schema compat):** do NOT use `make register-schemas` to check `score.avsc` — that tooling only handles subject `tx.canonical-value`; `tx.scores` has no registered subject. Verify compatibility with a direct fastavro check (a reader using the NEW schema decodes a record written with the OLD schema). The field you add is optional (`["null","long"]`, default null) and is BACKWARD-compatible.

B01.1 — Write `contracts/timestamps.md`: one table (stamp, component, pipeline point, clock, before/after commit) for replay_emit_ts_ms, connector_ts_ms, features_ts_ms, scorer_recv_ts_ms (new), scored_ts_ms, alert_ts_ms/latency_ms. Confirm each row against the code and quote the line that sets it (e.g. JoinHalvesFunction.java:85 for features_ts_ms; run.py:304-305 for the connector stamps; core.py for scored_ts_ms).

B01.2 — Tests first: (a) a fastavro compatibility test proving a NEW-schema reader decodes an OLD-schema `Score` record (per Correction 2); (b) a scorer unit test that `scorer_recv_ts_ms` is set and `<= scored_ts_ms`. Then add `scorer_recv_ts_ms: ["null","long"], default null` to `contracts/score.avsc`, and set it per Correction 1 (capture in service.py consume loop → pass into core.score_batch → write in the output dict). Do NOT run make register-schemas.

B01.3 — Replayer (`stream/replayer/replayer.py`): add a `--jitter-seed` option that deterministically spreads records within each minute, OFF by default. The parity target must refuse/ignore it (parity stays exact). Add a test that the same seed gives the same spread and that default behavior is unchanged.

B01.4 — OWNER-ONLY STUBS. Create `ops/latency_model.py` with `predict_watermark_wait_ms(event_ts_ms, partition_progress, B_ms, g_ms, v) -> float` and `ops/accounting.py` with `conservation(offsets, consumed, categories) -> list[PartitionAccount]`. Each: full signature, a docstring stating the exact contract, and `raise NotImplementedError("owner")`. Define the `PartitionAccount` dataclass (fields per the packet's accounting.json shape: boundary, partition, in, out{canonical|scored,dlq,late,dedup_dropped,held_at_end,in_flight_at_stop,retry_pending}, residual). Write tests that read cases from `planning/v2/b01_cases.md` and are marked xfail with reason "owner body not implemented" (so they turn green only once the owner implements the bodies). If `planning/v2/b01_cases.md` is absent, create a template with 2-3 empty case stubs and note it in the report.

B01.5 — `ops/latency_table.py`: a read-committed consumer over `tx.scores` recording src_partition + src_offset per record, joined to the alerts table by tx_id; writes `results/V2/b01/<run>/latency.parquet` with the columns in the packet §2. It must read every partition to its high offset and report per-partition counts. Test on a scratch topic with known contents: every record returned exactly once with correct partition+offset.

B01.6 — `ops/latency_fit.py`: `fit(latency_parquet) -> {r2, median_abs_err, p95_abs_err, signed_bias, n}` comparing `(features_ts_ms - connector_ts_ms)` against `predicted_watermark_wait_ms`; also report the distributions of `scorer_recv_ts_ms - features_ts_ms` (commit wait + transit) and `scored_ts_ms - scorer_recv_ts_ms` (scoring). This is assisted (not owner-only). Unit-test the stats on a synthetic parquet with a known R².

B01.7 — `ops/run_b01.py`: refuses to start unless `results/V2/b01/<run>/prediction.json` exists AND its `.sha256` sidecar is older than the run start. It drives the P2-E-B1 configs (watermark bound 0/60/120s; pacing by rate and by speed-up; `--poll-timeout` explicit and recorded) and the P2-E-B3 set (20 EOS fault runs, 20 ALO kill runs keeping topics, plus one run with an injected missing partition). Do NOT execute runs — just build the driver and a `--dry-run` that prints the planned matrix. Test the prediction-file gate (refuses without a prior hashed prediction).

B01.8 — Makefile targets `latency-fit RUN=<id>` and `accounting RUN=<id>` (and a `latency-table RUN=` if needed). Keep the existing targets intact.

CHEAP CHECKS allowed: `make test` for single files; `make topics`; a <=10,000-record scratch run. Do NOT run parity/restart-test/the 8h runs in this session.

STOP after B01.8 + the code-half tests pass. Run `make test` and paste output. Run `git diff --stat v1-final..HEAD` — it must show only allowed paths (contracts/score.avsc, contracts/timestamps.md, services/scorer/{service,core}.py, stream/replayer/replayer.py, ops/{latency_model,accounting,latency_fit,latency_table,run_b01}.py, Makefile, tests/**, docs/**, planning/v2/**, results/V2/b01/**). Then write `planning/v2/reports/P2-B01.md` with: whether v1 tooling already produced per-record rows (and was reused), the schema-compat check result, and a clear list of what remains OWNER-ONLY before the gate can run.

Do NOT: touch `stream/flink-features/**`, feature definitions, `canonical_tx.avsc`, `feature_vector.avsc`, existing stamps, `services/alerts/core.py` logic, `infra/**`, `data/**`. Do NOT implement the owner bodies. Do NOT start runs. Do NOT push.

## What you approve — and the J1 gate that comes AFTER your own work

In-session approvals (same discipline as B00):
- OK: commits per subtask (check message matches subtask); writes under contracts/ (score.avsc only), services/scorer/{service,core}.py, stream/replayer/replayer.py, ops/ (the named files), Makefile, tests/**, docs/**, planning/v2/**, results/V2/b01/**.
- SAY NO: any write under stream/flink-features/**, any edit to canonical_tx.avsc / feature_vector.avsc / existing stamps / services/alerts/core.py logic / infra/ / data/; any `make register-schemas` for score.avsc (wrong subject — see Correction 2); any attempt to run parity/restart/the 8h runs; any push.

### YOUR owner-only work, after Claude Code stops (this is the bulk of B01's hours):
1. Write `planning/v2/b01_cases.md`: concrete input→expected cases for the latency model and the conservation function. (These drive the xfail tests.)
2. Implement the bodies of `predict_watermark_wait_ms` (your watermark-wait model) and `conservation` (per-partition in/out/residual) BY HAND. Commit them (no AI co-author trailer — this is the owner-written core that fixes issue V1-13). The xfail tests should flip to pass.
3. Pre-flight for the gate: SSD mounted; `make flink-build`; STOP the compose connectors (parity/restart need the connectors down); `make up`.
4. Run the gate: `make test`, `make itest`, `make test-rls`, `make parity DS=hi_small` (MUST stay exact), `make restart-test DS=hi_small`.
5. For each P2-E-B1 config and each of the 40 accounting runs: write+hash `prediction.json` BEFORE the run, then `make`-drive the run via `ops/run_b01.py`. ~8 hours unattended total.
6. `make latency-fit RUN=` and `make accounting RUN=`; read the outputs.
   - **J1 passes** if R² >= 0.9 AND median abs err <= 15% of prediction in >=3 configs; 40/40 runs residual-zero or cause located; injected missing partition detected.
   - **If R² < 0.7: STOP, make no service-level claim, report signed bias by partition.** (This is a legitimate result, not a failure to hide.)
7. Do NOT delete topics from any run with a non-zero residual until you've read them.
8. Fill the LEDGER row with actual hours. B00 + B01 actuals feed the R1 recalibration that confirms/changes the V1.1 scope.
