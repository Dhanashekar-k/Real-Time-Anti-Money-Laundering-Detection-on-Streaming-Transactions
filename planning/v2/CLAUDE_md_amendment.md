# Proposed amendment to `CLAUDE.md` rule 9 (P2-B00, B00.7)

**Proposal only. `CLAUDE.md` is not edited by this batch; the owner reads this and applies it.**
Source of the new text: `07_BATCH_EXECUTION_WORKFLOW.md` (sections 2 to 5): a batch combines subtasks that share a
contract and a final state; cheap checks run during the work; the full gate runs once at the end.

## Rule 9 as it stands (line 24 of `CLAUDE.md`)

> 9. **Small, reviewable steps.** Plan first for anything spanning more than one file. Commit after each green step with a conventional message. Never push.

Why it needs changing: a milestone batch spans many files by design and runs its full gate once at the end, which this
rule's "plan first for anything spanning more than one file" and "after each green step" do not describe. The rule must
not be read as forbidding a batch, and it must not be loosened on anything else.

## Proposed replacement

> 9. **Small, reviewable steps; milestone batches by packet.**
>    - **Default.** Plan first for anything spanning more than one file. Commit after each green step with a conventional message. Work on a branch, never on `main`.
>    - **Milestone batch.** When the owner hands over an execution packet (a written batch specification that names every file the batch may change, the files it must not touch, its subtasks in dependency order, its tests and its end-of-batch gate), the packet is the plan. Implement all its subtasks in dependency order on one branch. Run cheap checks (lint, the new unit tests, `git diff --stat`) as you go and the full gate once, at the end. Commit after each green subtask with a conventional message. Then stop and write the batch report (files changed, decisions, deviations, errors, anything not done, the owner-only follow-ups); do not start the next batch.
>    - **Split, do not combine** across: an incompatible schema or API change; a data migration; authentication or authorization; transaction or checkpoint semantics; an irreversible operation; any cloud provisioning. If a packet cannot name every file it may change, it is too large: stop and say so.
>    - **A broken assumption stops the batch.** If a contract the packet relies on turns out to be false, stop the dependent subtasks and report; do not invent an alternative. Never change a test, a threshold, a holdout, a label or an acceptance rule to make a gate pass.
>    - **Never push.** A batch ends with local commits. `git push`, creating or moving a remote tag, and opening a pull request are the owner's, every time, in that session.
>    - **A batch widens nothing else.** Rules 1 to 8, 10 and 11 apply to a batch exactly as they apply to a single step: no invented metric, no label leakage, tests first for the listed areas, `OWNER: human` code is scaffolded and not written, provenance acceptance is human-only, every `cloud-*` target needs the owner's approval one by one, no raw `terraform apply/destroy`, `helm install/uninstall`, `kubectl apply/delete` or destructive `aws` command, no auto-approve flag, secrets stay unread, big data stays out of context, pinned versions, the Free-plan limits and tenant isolation. A packet cannot grant an exception to any of them; only the owner, by editing this file, can.

## What does not change

- "Never push" stays, in the same words and in the same rule.
- Rule 5 (cloud safety) and rule 10 (the Free plan) are untouched and are not weakened by a batch; a batch that needs cloud
  provisioning is a separate batch and each `cloud-*` call is approved on its own.
- Rule 4 (human-owned code) and the provenance rule (D68) are untouched: a batch scaffolds `OWNER: human` code and `TODO(human)` markers.
- "Commit after each green step" becomes "after each green subtask" inside a batch; there is no batch-sized commit.

## What it permits that the old rule left unclear

- A multi-file change without a separate written plan per file, when a packet exists.
- Running the full test gate once per batch instead of after every step (cheap checks still run during the work).
- Several subtasks on one branch with several commits, reported together at the end.

## Notes for the owner when applying it

1. Replace line 24 only. Do not renumber; other files refer to "rule 9" by number.
2. `CLAUDE.md` rule 4 lists the owner modules; the packets name theirs again, and the stricter reading wins.
3. If you want the batch workflow's wording to match exactly, the source is `07_BATCH_EXECUTION_WORKFLOW.md` section 4,
   standing rules 1 to 9 (no destructive action, push, paid call, infrastructure apply or outreach without the
   owner's approval in that session; holdouts and acceptance rules never changed to pass a test; a known-good checkpoint
   before each risky batch).
4. Record the change in `docs/decisions.md` as a decision (a one-line entry pointing to this file), per the file's own rule.
