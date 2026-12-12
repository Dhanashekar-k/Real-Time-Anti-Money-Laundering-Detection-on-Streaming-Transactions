# Decision: the visibility model (gate J2)

**Status: OPEN. This file is a template. Claude Code did not choose; the owner decides and signs below.**
Prepared in P2-B00. The decision gates P2-B02 (identity, authorization and visibility) and P2-B05 (contract
checks K2-K5, K7). Once signed, add a one-line entry to [`docs/decisions.md`](../decisions.md) pointing here.

## The question

Who may see what, across banks? The system holds several banks' transactions in one pipeline. Two things can
cross a bank boundary, and V1 does not say which is intended:

1. **Computation:** the Flink and Spark features, and onboarding checks, can read other banks' data.
2. **Display:** the evidence a reviewer sees (and the prompt a model sees) can include other banks' rows.

## What V1 does today (read from the code and the audit; not a decision)

- Postgres row-level security keeps each bank's cases apart; 32/32 checks and 20/20 negative controls pass
  (`results/M07/hi_small/isolation.json`).
- The review API takes the tenant and role from unauthenticated headers (`services/api/app.py`).
- The features are computed over a pooled cross-bank graph; the evidence query
  (`NEIGHBORS_SQL`, `services/agent/evidence.py`) reads a lake table that holds all banks, so a case's evidence
  and the model's prompt can include second-ring edges between two other banks' accounts.
- Source: `planning/v2/V1_EVIDENCE_AUDIT.md`, section 5.7. The audit's description is that the system behaves as a
  consortium for features and evidence and as isolated tenants for cases.

## Option A: consortium

Features and onboarding checks may use cross-bank data. Evidence shown to a reviewer is limited to that
reviewer's own bank's transactions and the counterpart legs of those transactions.

Consequences for **P2-B02**:
- The visibility filter on the evidence query (subtask B02.6) is written and tested: transactions where the
  reviewer's bank is a party, plus counterpart legs; nothing between two other banks (property test `P2-S2`,
  10,000 generated cases with zero rows outside policy).
- Features keep the pooled graph; no feature change is needed in B02. The scoped-evidence work is the visible change.
- The prompt a model sees is scoped by the same filter (so the draft worker, which connects as `aml_service` with
  `BYPASSRLS`, must not read past it).
- The threat note says what is and is not covered: pooled features are by design.

Consequences for **P2-B05**:
- K4 (the referential check: do the accounts in a new bank's sample appear in other banks' data?) is available,
  and `onboarding/reference.py` can build reference statistics (account fingerprints, amount distributions,
  format mix) from existing tenants.
- Fault classes that need cross-bank data are declared "detectable with consortium data" in the pre-registration.
- The unknown to measure: how much counterparty overlap exists for K4 to use.

## Option B: private

No cross-bank evidence and no cross-bank checks. Each bank's data is used only for that bank.

Consequences for **P2-B02**:
- The evidence query is scoped to the reviewer's bank only, which is a stricter filter than option A.
- The pooled features are no longer defensible: either the feature job is partitioned per bank (a change to
  `stream/` and the batch features, which is more than B02 plans), or the descriptions must say that features
  are pooled. The owner decides which; this is the larger cost of option B and is not in the B02 estimate.
- The service identity that reads across tenants has to be re-examined.

Consequences for **P2-B05**:
- K4 is unavailable. Identity fields (account and bank keys) are always asked at onboarding and cannot be checked
  against other banks.
- Fault classes that need cross-bank data are declared "undetectable" in the pre-registration, and the product
  says so (the owner sign-off question of B05: "Which fault classes remain invisible, and does the product say so?").
- `onboarding/reference.py` keeps only per-tenant statistics.

## Comparison at a glance

| | A: consortium | B: private |
|---|---|---|
| Features across banks | allowed | not allowed (or declared pooled) |
| Evidence shown to a reviewer | own bank plus counterpart legs | own bank only |
| K4 referential check (B05) | available | unavailable; identity fields always asked |
| Pooled feature graph (V1 today) | consistent | needs rework or a stated exception |
| Extra work outside the B02/B05 plan | none identified | per-bank feature partition, if the graph is not to stay pooled |

## Decision

Chosen option (write `A` or `B`):

Reason (one paragraph, in the owner's words):

Exceptions or conditions:

## Signature

Owner:  ______________________   Date: ______________

Recorded in `docs/decisions.md` as: ______________   LEDGER gate J2 updated: [ ]
