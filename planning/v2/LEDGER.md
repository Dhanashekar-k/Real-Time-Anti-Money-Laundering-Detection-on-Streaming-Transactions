# Progress ledger — stream-aml V2 (Scenario B)

Authority: `Final_Approved_B` version B-1.0. Updated at every checkpoint. Estimates come from planbook section 3.3
(`milestones_B.csv`); they are copied here, not edited.

## Freeze point

| Item | Value |
|---|---|
| Tag | `v1-final` (annotated, local only, not pushed) |
| Tagged commit | `18d78f33bc57d4e91fd837b176bffcf116bd6e82` (`18d78f3`) |
| Tag object | `9dce3efb8749a9a14f74370d84d248e00742d60e` |
| Tag message | "V1 frozen before V2 Scenario B" |
| Date | 2026-12-11 |
| Working branch | `v2` (local, created from `main` at `18d78f3`) |
| Pushed | No. The 12 local commits and the tag are pushed only by the owner. |

## Batches

Status values: not started / prepared / implementing / verifying / signed / cut. Owner hours are low / base / high
from planbook section 3.3. "Actual h" is filled by the owner.

| Batch | Release | Scope | Status | Started | Signed | Est. owner h (low / base / high) | Actual h | Unattended runtime h (est.) | Direct cost est. (low / base / high) | Cost actual | Gate result | Checkpoint commit | Notes |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| P2-B00 | V1.1 | Truth-up, freeze, visibility decision, leakage-free detection headline | verifying | 2026-12-11 | | 9 / 11.5 / 18 | | 0.5 | $0 / $0 / $0 | | J2 open; `make test` 2542 passed, `make results` unchanged | 118b0a0 | Claude Code part done; see `reports/P2-B00.md`; owner follow-ups open |
| P2-B01 | V1.1 | Stage timestamps, latency model, per-partition record accounting (local) | not started | | | 27 / 35.5 / 54.5 | | 8 | $0 / $0 / $0 | | | | |
| P2-B02 | V1.1 | Identity, authorization and visibility: OIDC, RBAC, tenant propagation, scoped evidence; V1.1 release | not started | | | 24.5 / 32.5 / 50 | | 0.5 | $0 / $0 / $0 | | | | Depends on the visibility decision |
| P2-B03 | V2 | Streaming depth (local): real-time replay, controlled disorder, load ladder, long outage, service-level statement | not started | | | 20.5 / 27 / 41 | | 14 | $0 / $0 / $0 | | | | |
| P2-B04 | V2 | Cloud operations validation on EKS (session A): latency, throughput with scaling, failure and recovery drills | not started | | | 25.5 / 33 / 51.5 | | 8 | $7 / $14 / $22 | | | | Cloud: owner approves each `cloud-*` target |
| P2-B05 | V2 | Contract checks K2-K5, K7 and mutation harness | not started | | | 35.5 / 45.5 / 69.5 | | 1 | $0 / $1 / $2 | | | | K4 depends on the visibility decision |
| P2-B06 | V2 | Schema inference engine: profiler, candidates, constraint-guided selection, calibration, abstention, questions | not started | | | 34 / 44 / 68 | | 0.5 | $5 / $12 / $25 | | | | |
| P2-B07 | V2 | Approvals and versioned rollout: state machine, maker-checker, hash pin, shadow, rollback, canary | not started | | | 19.5 / 26 / 40 | | 0.5 | $0 / $0 / $0 | | | | |
| P2-B08 | V2 | Public formats, independent authors, timed onboarding, proposer comparison, integrator sessions | not started | | | 38 / 48.5 / 73.5 | | 1 | $3 / $108 / $165 | | | | External wait about 18 days |
| P2-B09 | V2 | Release: end-to-end demo (cloud session B or kind), draft limits, CI, scorecard, mastery drill | not started | | | 22.5 / 29 / 44 | | 7 | $6 / $10 / $15 | | | | |
| **P2 total** | | | | | | 256 / 332.5 / 510 | | 41 | $21 / $145 / $229 | | | | |

Releases: V1.1 = B00, B01, B02 (60.5 / 79.5 / 122.5 h). V2 = all ten.

### P2-B00 hour split (base, from the planbook)

Prep 1 · AI-assisted implementation and review 4 · unaided learning and coding 3 · debugging 1 · validation 2.5 · external 0.

## Gates and decisions

| Date | Gate or decision | Rule applied | Evidence (path) | Outcome | Signed by |
|---|---|---|---|---|---|
| | J2: visibility model | Owner decision | `docs/decisions/visibility.md` | open (template only) | |

## Approvals to spend, deploy, push or contact

| Date | What | Amount or scope approved | Spent | Remaining in envelope |
|---|---|---|---|---|
| | `git push` of 12 local commits and `v1-final` | not approved | | |

## Verification tasks

| ID | Question | Answer | Evidence | Date |
|---|---|---|---|---|
| VT-04 | Do per-row scores for the tuned model exist outside `data/`? | No (B00_DRIFT_CHECK.md, section C) | `planning/v2/B00_DRIFT_CHECK.md` | 2026-12-11 |
| VT-20 | Residual cloud resources? | Open: owner runs `make teardown-check STACK=all` | | |

## Open issues

| # | Found in | Description | Blocks | Owner | Status |
|---|---|---|---|---|---|
| 1 | P2-B00 | Visibility decision not made | B02, B05 | owner | open |
| 2 | P2-B00 | Rule 9 amendment not applied to `CLAUDE.md` | batch execution | owner | open |
| 3 | P2-B00 | Re-score against real data not run (optional) | fresh headline number | owner | open |

## Recalibration (`R1`)

| After batches | Actual / base by category | Verification failures and minutes to locate | Decision (keep / cut / stop) |
|---|---|---|---|
| B00 + B01 | | | |
