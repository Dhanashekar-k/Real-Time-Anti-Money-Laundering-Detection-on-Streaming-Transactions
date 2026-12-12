# P2-B01 — Drift check (prep session, 2026-12-11, after B00 signed-local)

Against live repo, branch `v2`, HEAD `4fee826` (B00 done). v1-final = `18d78f3`.

## A. Premises in the packet — verified
| Packet claim | Live state | Verdict |
|---|---|---|
| `features_ts_ms` set by Flink `JoinHalvesFunction` before commit | `JoinHalvesFunction.java:85` `setFeaturesTsMs(System.currentTimeMillis())` at emission | TRUE — Flink untouched, good |
| `replay_emit_ts_ms` by replayer, `connector_ts_ms` by connector | connector runner `stream/connectors/run.py:304-305` sets both | TRUE |
| `scored_ts_ms` after scoring | set in `services/scorer/core.py:178` (`now_ms`), not service.py | see Correction 1 |
| All named files exist | yes; replayer = `stream/replayer/replayer.py` | TRUE |
| `ops/reconcile.py:compare` is OWNER:human | line 80 `# OWNER: human` | TRUE |
| gate targets parity/restart-test | exist; need DS=, SSD mounted, flink-build, compose connectors STOPPED | TRUE |

## B. Prerequisites
B00 depends: signed-local (tag v1-final at 18d78f3, branch v2, LEDGER written). Visibility decision NOT yet signed — B01 does NOT need it (B02/B05 do). **Clean to start B01.**

## C. Corrections to the packet text (prep role; architecture unchanged)
1. **New field location.** Packet §3 says set `scorer_recv_ts_ms` in `services/scorer/service.py`. Reality: `service.py:run_once` is the consume loop (`for m in consumer.consume(...)`, line 99); `core.py:score_batch` writes all stamps (line 106-178). So: capture the receive time in `service.py`'s consume loop and thread it into `core.score_batch(...)`, which writes `scorer_recv_ts_ms` next to the other stamps. BOTH files change (both are on the allowed list).
2. **Schema-compat check subject.** Packet B01.2 says verify via `make register-schemas`. Reality: `stream/connectors/registry.py` is hardwired to subject `tx.canonical-value` only; there is NO registered subject for `tx.scores-value`, and `make register-schemas` only handles canonical. So the `score.avsc` compat check must be a direct fastavro reader/writer check (new-reader reads old-writer), NOT the registry. The change itself (optional long, default null) IS BACKWARD-compatible and will pass. Neither packet stop-condition triggers.

## D. Owner-only in B01
Bodies of `ops/latency_model.py:predict_watermark_wait_ms` and `ops/accounting.py:conservation`; `planning/v2/b01_cases.md` (the owner's test cases for those two); every `prediction.json` (written+hashed before each run); starting the ~8h of runs; reading residuals. Claude Code writes signatures + NotImplementedError("owner") + expected-fail tests ONLY.
