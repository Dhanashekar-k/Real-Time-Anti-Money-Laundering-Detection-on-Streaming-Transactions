# FDE Validation Plan and Resume Impact — `stream-aml`

Planning date: 2026-12-11. **No outreach has been made and none should be made before the cross-project review.** No adoption, testimonial or customer is claimed anywhere in this plan.

---

## 0. Bottom line

- The AML project has no evidence from anyone but its author. Software features do not substitute for that. [Certain]
- Real customers are out of reach for a student project in a regulated domain, and the plan does not pretend otherwise. What is reachable: **practitioners** who can say whether the problem is real, and **independent engineers** who can show whether someone else can integrate with and operate the system.
- The existing portfolio already has one user-feedback credit (the SEC project's one-day beta with 9 users, per the resume) and one adoption credit (Zeru adopting the scoring method, per the resume). This plan adds what those do not show: **discovery before solution, requirements that originate outside the author, integration with formats the author did not design, and acceptance tests run by other people.**
- Three current resume lines should be changed this week regardless of V2 (§5).

---

## 1. What counts as evidence

These are not interchangeable, and each claim must name which one it rests on.

| Participant type | Who | What it can support | What it cannot support |
|---|---|---|---|
| Real customer | An organisation using the system on its own data with something at stake | Adoption, business value | Not attainable here. Never implied |
| **Practitioner** | AML investigator or transaction-monitoring analyst; BSA/compliance officer; model-risk reviewer; data-integration engineer at a bank, fintech or compliance vendor | That a problem exists and how it shows up; whether a requirement is right; face validity of a design; acceptance of a demo on synthetic data | Adoption; productivity at their employer; anything about their employer's data |
| **Independent engineer** | An engineer or graduate student with no prior exposure to the system | Whether the runbook works; time to integrate; authorship of blind formats; reproducibility | Domain validity |
| Friend or classmate who has seen the system | — | Piloting a protocol | Anything quotable |
| Simulated engagement | Self-authored "banks" and "analysts" | Nothing external | — |

**What the portfolio already has (resume assertions; not verified here):**
- SEC project: a one-day beta with 9 users, 118 questions triaged by failure type, a same-day release fixing 13 of 14 wrongly refused questions. That shows a feedback-to-fix loop with general users.
- Zeru: the employer adopted the scoring method for its own airdrops. That shows an internal stakeholder acting on the work.

**What AML V2 should add, so the three do not repeat each other:**

| New evidence | Why it is different |
|---|---|
| Problem discovery with domain practitioners *before* design | The SEC beta tested a finished tool; this tests whether the problem and requirements are right |
| A written chain from interview → requirement → design choice → acceptance test | Requirements traceability is what an FDE produces in the first weeks of an engagement |
| Integration with data formats designed by someone else, timed | Neither prior credit involves integrating with a counterpart's system |
| Acceptance testing performed by other people from a runbook | Shows handover, not just construction |
| A latency and review requirement stated by a practitioner | Replaces a self-set target (2 s p99) that V1 could not justify |

---

## 2. The plan

Three tracks. Track 2 can succeed even if Track 1 does not.

### Track 1 — Practitioner discovery (problem before solution)

**Goal.** 5–8 conversations of 30 minutes. Learn how alerts are worked and how new data sources are brought on, in their words, before showing anything.

**Who to look for.** At least three people who have worked alerts or cases (investigators, transaction-monitoring analysts, QA reviewers); at least two who have onboarded or integrated data feeds at a bank, payments firm or compliance vendor; one or two from compliance management or model risk.

**Where to look (no outreach yet).**
1. Ohio State alumni working in bank operations and compliance. Columbus hosts large bank operations centres and at least one regional bank headquarters, which makes local practitioners more likely than in most cities. [Likely; verify current presence before relying on it]
2. Introductions through faculty, the research advisor, and former colleagues at Zeru (crypto compliance is adjacent).
3. The local chapter of a professional AML association, and its public events.
4. Second-degree connections on LinkedIn with a specific, short ask.
5. Practitioner communities online, as a last resort (lower trust, harder to verify roles).

**The ask (draft, not to be sent yet).** "I'm a graduate student who built a transaction-monitoring prototype on public synthetic data. Before I change it, I want to understand how this work is really done. Could I ask you about your own experience for 30 minutes? I won't ask about your employer's data or customers, and I'm not selling anything."

**Ground rules.**
- Informed participation: say what it is for, that notes are kept under a code (P1, P2 …), that they can stop or withdraw, and that no employer is named in anything public.
- Ask about their experience and general practice. Do not ask for, and do not write down, anything confidential to an employer. If it is offered, do not record it.
- No recording without explicit permission. Notes only by default.
- A small thank-you (a $15–25 gift card or a donation in their name) is optional; say so in advance if offered.
- If any of this might be published beyond a portfolio write-up, ask the university's research-ethics office first whether a determination is needed. [Unclear; check]

**Interview guide.** Ask about the last real instance, not opinions or hypotheticals. Do not describe your system until the final five minutes, if at all.

1. *Role.* "What does a normal week look like for you?"
2. *Last instance.* "Tell me about the last alert you worked from start to finish." or "Tell me about the last time your team took on a new data feed."
3. *Where time goes.* "Which part took longest? What were you waiting for?"
4. *Evidence.* "What did you look at before deciding? In which systems? What did you wish you had?"
5. *Being wrong.* "Tell me about a time something looked fine and turned out to be wrong." (For integration people: "…a feed that loaded cleanly and was wrong.") "How was it found? How long after?"
6. *Timing.* "How soon after a transaction does an alert need to exist? Who set that? What actually happens in the first hour, and the first day?"
7. *Narratives.* "What does a good case narrative contain? What gets one sent back?"
8. *Automation.* "Have you worked with drafted summaries or automated scoring? What made you trust or distrust them? What do you need to be able to check?"
9. *Controls.* "Who signs off on a new rule, threshold or data mapping? What is recorded?"
10. *Close.* "What should I have asked? Who else should I talk to? May I come back in a few weeks and show you something?"

**Synthesis.** Within 24 hours of each conversation, write the notes into the requirements template below. After five, cluster the problems, count how many independent people raised each, and mark which V2 design choices they support, contradict or do not touch. A requirement raised by one person is an anecdote; say so.

### Track 2 — Independent integration

**2a. Blind format authors (3–5 engineers, about 2 hours each).**

Protocol, designed so scoring needs no trust in prose:
1. The author receives 1,000 canonical synthetic records and a one-page brief: "You are a bank's export team. Design the file your core system would send for these transfers. Include at least four realistic quirks of your choosing (structure, encodings, dates, identifiers, amounts, enumerations). Do not read our connector documentation."
2. The author writes a small script that renders the canonical records into their format, using whatever tools they like, and returns: a rendered sample, a second rendered file for scoring, and informal notes of the kind a real customer would send (incomplete on purpose).
3. The owner sees only the sample and the notes. The author's script and exact semantics stay sealed until scoring.
4. The owner onboards the format solo, timed, logging every code change.
5. Scoring is exact: the canonical output of the owner's mapping on the scoring file is compared record by record with the original canonical records.

Disclose in every write-up who the authors were (for example "five engineers, three of them classmates") and that the content is synthetic.

**2b. Public-standard formats (no recruitment needed).** Two or three payment message formats defined by standards bodies, rendered with synthetic content. They are independent of the engine by construction and will require new engine operations; the count is reported.

**2c. Independent integrators (3 measured + 1 pilot, 90 minutes each).** An engineer who has never seen the system receives the runbook, a sample in one blind format and its notes, and is asked to bring the bank to an approved, checked state and replay one day. They think aloud; the owner observes and does not help unless asked; every intervention is logged with its time. Afterwards: five short questions (what was unclear, what they distrusted, what they would need before doing this for a real counterpart). Fix the runbook after the pilot only; the three measured sessions use the frozen runbook.

### Track 3 — Demonstration, feedback and acceptance (only with practitioners from Track 1)

Second session, 30–45 minutes, with at least three returning practitioners.
- **For investigators:** five synthetic cases with the investigation output. Two contain a seeded error (a wrong direction in a claim; an omitted counter-evidence). Ask: what would you do with this case; what is wrong or missing; what would you need to check. Record whether seeded errors are noticed.
- **For integration engineers:** the contract report for a seeded faulty mapping. Ask them to say what is wrong and what they would ask the bank. Record time to a correct diagnosis.
- **Acceptance** is judged against criteria written beforehand from Track 1's requirements, not against whether people say they like it.

---

## 3. Templates

**Requirement record**

| Field | Content |
|---|---|
| ID | R-nn |
| Source | Participant code(s), date(s); number of independent people who raised it |
| Statement | "When ⟨situation⟩, a ⟨role⟩ needs ⟨capability⟩ so that ⟨outcome⟩." |
| Evidence | Paraphrase of what was said about a real past instance (no employer detail) |
| Priority | Must / should / could, with the reason |
| Acceptance criterion | Observable and measurable (see below) |
| Design response | Which V2 component addresses it, or "not addressed" with the reason |
| Test | The acceptance test or experiment id that checks it |
| Status | Open / met / not met / dropped |

**Acceptance criteria (examples of the form; the content comes from interviews)**
- "Given a mapping with one seeded silent fault, an engineer identifies the faulty field from the contract report within 5 minutes in at least 4 of 5 trials."
- "An engineer who has not seen the system reaches an approved mapping and a clean replayed day from the runbook in under ⟨N⟩ minutes with at most ⟨K⟩ interventions, in at least 2 of 3 sessions."
- "Every factual sentence in a case narrative can be traced by a reviewer to a listed transaction in under 30 seconds, in at least 9 of 10 sampled sentences."
- "An alert exists within ⟨T⟩ of the transaction, where ⟨T⟩ is the value practitioners gave, at the stated late-data rate."

**Evaluation protocol**
- Protocols, tasks and criteria are committed before the first session.
- One pilot per protocol; pilots are not counted.
- Report counts with denominators and who the participants were by type. With these sample sizes there are no significance tests and no percentages without the fraction beside them.
- Keep the anonymised notes and the requirement records in the repository; keep the code-to-person link out of it.

---

## 4. If practitioners cannot be recruited

After four weeks with fewer than five practitioner conversations:

1. Continue Track 2 unchanged. It needs only engineers.
2. Replace Track 1 with **desk requirements** from published sources (regulatory guidance on suspicious-activity narratives and monitoring, industry statements on monitoring effectiveness), each requirement citing its document.
3. Ask one faculty member or one practitioner for a single critical review of the requirements list, if even one can be found.
4. Drop Track 3.

**Reduced evidentiary value, stated plainly:** the result is "independently integrated and operated by engineers who did not build it, against requirements derived from published guidance". It is not practitioner-validated, and no sentence may suggest that analysts or banks were involved. This is still more than V1 has.

---

## 5. Wording to correct now (current resumes, current evidence)

These use V1's measured numbers and need no new work. Sources are in `V1_EVIDENCE_AUDIT.md` §4.

| Resume | Current wording | Problem | Wording the evidence supports |
|---|---|---|---|
| SDE 1 | "…exactly-once processing and a 2.2 s median ingest-to-alert latency" | The median holds only at about 386× replay speed; at real time the design waits 2–3 minutes for the watermark. p99 was 10.3 s | "…with an exactly-once Flink stage and idempotent alert writes: 0 lost or duplicate alerts across 20 fault-injection runs" (drop the latency figure until cluster B is done) |
| SDE 3 | "…verified through fault injection that no records are lost or duplicated" | True for 20 exactly-once chaos runs and 5 restarts; one at-least-once run lost rows and 398 EKS messages are unexplained | "…match bit for bit on 5.08M rows; exactly-once output in 5 of 5 kill-and-restart tests" |
| SDE 4, AI 1 | "an LLM agent drafts…" | One structured-output call with a validator and one retry; the tool-using variant was cut | "LLM-drafted case summaries behind a validator that rejects citations absent from the evidence" |
| AI 3 | "cutting unsupported claims from up to 29.5% of raw drafts to none shown" | 29.5% is Haiku; production is Sonnet at 3.0%. The validator checks that cited ids, accounts and amounts exist, not that statements follow. The zero is by construction | "a validator that rejects any draft citing a transaction, account or amount not in the evidence: 3% of first drafts from the production model (30% from the smallest model) were rejected and none reached the reviewer" |
| AI 3 | "benchmarked three LLMs on … prompt-injection resistance" | 30 attacks, one trial each, on a field the product does not have | "compared three models on grounding and cost, and probed them with 30 injection attempts" |
| AI 2 & 4 | Results for the tuned model next to "Served the model on Kafka and Flink" | The stream serves the HI-Small model (tail-free F1 0.49); the tuned model was evaluated in batch only | Keep the two in separate bullets and say "served a model in the stream"; do not let the reader infer it is the same one |
| AI 4 | "drift monitoring and a gated model-promotion workflow" | The gate rejected every retrain including an unchanged one; the drift monitor missed a 3× shift on a 4-bank-day calibration | "measured retraining noise over 10 seeds (σ 0.012 against gate tolerances of 0.002–0.005) and showed the promotion gate rejected even an unchanged model" (a rigor story), and drop drift monitoring |
| All | "7× more laundering … 97% fewer false alarms at the same alert volume" | Threshold matched on test rows; baseline is the project's own rule (precision 14%, recall 2.5%) | Until the validation-chosen re-score exists: "…against a tuned rules baseline; at a threshold frozen on validation, F1 0.59 vs 0.04 on 35.9M held-out transactions". After M0, quote the validation-chosen matched-volume numbers |
| FDE 1 | "for bank compliance analysts" | No analyst was involved | "modelled on a bank compliance review workflow" |
| FDE 2 | "a third bank … was added with 4 YAML files and no code changes" | True of the commit; guided, untimed, self-designed format, platform generalised first | Keep, and be ready to say all four caveats. Stronger: add the finding "…and found that an LLM mapping assistant passed validation while mis-mapping account ids in every record" |
| FDE 3 | "every decision audit-logged under maker-checker approval" | The README says nothing in the running system uses the maker-checker table | "every decision audit-logged" |
| FDE 4 | "tenant-level data isolation" | Cases are isolated by row-level security; the API is unauthenticated; features and evidence use a pooled cross-bank graph | "per-bank thresholds and row-level case isolation in Postgres (20 of 20 negative controls caught)" |

One item outside this project's scope, flagged once: the resumes show the MS as ending August 2026. New-graduate postings filter on the conferral date; make sure the date shown is the one a verification will return.

---

## 6. Review from three hiring perspectives

### FDE (highest priority)

| | |
|---|---|
| **Defensible today** | Config-driven ingestion of three formats; per-bank isolation of case data with negative controls; a deployment someone could repeat from a runbook; a one-command demo; an honest account of an LLM assistant that was confidently wrong; (elsewhere) a beta loop and an adopted method |
| **Gaps** | No requirement from anyone else; no independent integration; no authentication; a latency target with no owner; simulated counterparts |
| **Skeptical questions** | "Whose problem was this?" · "Who besides you has run it?" · "Your banks are a hash function; what happens with a format you didn't design?" · "How do you know a mapping is right?" · "How is the tenant authenticated?" · "Why 2 seconds?" |
| **V2 evidence that answers them** | Requirements traced to interviews; blind formats with an escape rate and a timed onboarding; sessions with independent integrators; identity from verified tokens through to evidence; a service level stated from a requirement |

### AI Engineer

| | |
|---|---|
| **Defensible today** | Evaluation discipline (pre-registration, intervals, paired tests, kept negatives); measured raw grounding rates per model; a cost-quality decision reversed by data (the cascade); the mapping-assistant failure analysis |
| **Gaps** | No agent; shallow validator; weak typology result; no non-LLM baseline; no trajectory evaluation; a promotion gate that does not work |
| **Skeptical questions** | "This is one API call; where is the agent?" · "Your zero is by construction." · "49%?" · "Did a graph algorithm do better?" · "What could an attacker actually do?" · "Which parts did you write?" |
| **V2 evidence that answers them** | A deterministic baseline and an agent compared at equal budget under a pre-registered rule; machine-verified claims; enforced properties reported apart from observed compliance; a gate that passes a no-change control |

### SDE

| | |
|---|---|
| **Defensible today** | Bit-for-bit batch/stream parity; exactly-once restarts; reconciled fault runs; idempotent outbox; row-level security with controls; about 2,000 tests; the Glue skew fix |
| **Gaps** | Cannot yet explain the latency tail from first principles; an unexplained loss; no end-to-end throughput; authorship |
| **Skeptical questions** | "Why is p99 ten seconds?" · "Exactly-once where, exactly?" · "What breaks first at 10× load?" · "Walk me through the keyed process function. Did you write it?" |
| **V2 evidence that answers them** | A latency model with predictions made before runs; per-partition accounting with zero residual; the located loss; a long-outage test; cores written by hand |

---

## 7. Conditional future bullets

Placeholders only. Each may be used only when its experiment has run and the number is in a results file. If a result is poor, the bullet changes or is dropped.

| # | Role | Bullet (placeholders in ⟨⟩) | Required experiment | Baseline | Caveat to keep ready | Ownership evidence |
|---|---|---|---|---|---|---|
| 1 | FDE | "Onboarded ⟨N⟩ bank formats I did not design (⟨public payment standards / independently authored⟩) by configuration in a median of ⟨M⟩ minutes; semantic contract checks caught ⟨K⟩% of ⟨J⟩ injected mapping faults that parse-level validation missed" | E-A1, E-A2, E-A3 | V1 structural check on the same faults | Synthetic content; authors were engineers; ⟨C⟩ formats needed code | Hand-written checks and mutation operators; timed logs |
| 2 | FDE | "Interviewed ⟨P⟩ AML and data-integration practitioners before redesign, turned ⟨R⟩ requirements into acceptance tests, and passed ⟨X⟩ of ⟨Y⟩ in sessions run by ⟨Q⟩ people who had not seen the system" | Tracks 1–3 | None (new) | Practitioners, not customers; no employer data; small numbers | Requirement records; session logs |
| 3 | FDE | "⟨N⟩ engineers new to the system brought a new bank format to an approved state from the runbook in ⟨M⟩ minutes with ⟨I⟩ interventions" | Track 2c | None | Engineers, not bank staff | Frozen runbook; intervention log |
| 4 | FDE / SDE | "Replaced header-based identity with OIDC and extended tenant isolation from case tables to evidence retrieval; ⟨C⟩ of ⟨C⟩ API-level negative controls caught" | S1, C6 | V1 accepted any header | Local identity provider | Control suite |
| 5 | SDE | "Traced a ⟨p99⟩ s alert-latency tail to event-time watermark wait with a model that predicts per-record latency (R² ⟨r⟩), then set per-source bounds from measured lateness to reach p99 ⟨x⟩ s at real-time speed with a late rate of ⟨l⟩" | E-B1, E-B2 | V1 configuration, predicted ≥ 120 s at real time | One laptop; synthetic disorder | Prediction log written before runs; hand-written model |
| 6 | SDE | "Added per-partition record accounting; ⟨n⟩ of ⟨n⟩ fault runs reconcile to zero, and a previously unexplained loss of two output partitions was located in ⟨layer⟩" | E-B3 | V1: 398 of 945,000 and one 16.7% loss unexplained | If not reproduced: "bounded at 0 of 20 with a detector shown to work" | Accounting check |
| 7 | AI | "Compared a deterministic graph investigator, a fixed LLM workflow and a tool-using agent at equal budget on ⟨N⟩ alerts: ⟨winner⟩ recovered ⟨R⟩% of the laundering subgraph against ⟨B⟩% for fixed retrieval; ⟨adopted / rejected⟩ the agent by a pre-registered rule" | E-C1 | V1 builder: 57.4% of knowable pattern transactions | Template-generated patterns favour the deterministic arm | Hand-written verifier and search; raw tool loop |
| 8 | AI | "Replaced existence-only citation checks with typed, machine-verified claims; typologies asserted on false-positive alerts fell from 32% to ⟨X⟩% (⟨n⟩ cases)" | E-C2 | 16 of 50 | Verifies structure, not emphasis | Verifier |
| 9 | AI | "Confined the investigation tools to read-only, tenant- and time-scoped queries: 0 out-of-policy rows in ⟨10^k⟩ generated adversarial calls; model compliance reported separately" | E-C3 | V1 evidence query had no tenant filter | Property tests cover what they generate | Filter and tests |
| 10 | AI | "Rebuilt the promotion gate as a paired-bootstrap non-inferiority test: passes ⟨a⟩ of 20 unchanged retrains (the old gate passed none) and rejects ⟨b⟩ of 20 degraded models" | E-S3 | D73 | HI-Small only | Gate code |
| 11 | AI | "On ⟨dataset⟩, never used in development, the frozen model scored F1 ⟨x⟩ against ⟨y⟩ for rules" | S5b | Published figures for context only | Same generator; likely a low number | One logged read |

---

## 8. Skills listed versus mastery shown

A skill belongs on the resume if you can survive ten minutes of follow-up on it without notes.

| Skill line (as on the resumes) | Present in the AML repo? | Who wrote the AML code | Independently verified mastery |
|---|---|---|---|
| Kafka, Flink, Spark, Iceberg, Glue, Athena | Yes | Claude Code, directed by the owner | Not yet; cluster B exercises target Kafka and Flink |
| Postgres, row-level security, FastAPI, React | Yes | Claude Code | Not yet; M1 targets the API and RLS |
| XGBoost, Optuna, SHAP, MLflow, SageMaker | Yes | Claude Code | Partly (owner made the protocol decisions) |
| Docker, Kubernetes, Helm, Terraform | Yes | Claude Code | Not yet; out of V2 scope |
| Prompt engineering, structured outputs, LLM evaluation | Yes | Mixed; protocols are the owner's | Partly |
| "Tool-use agents", "Agentic workflows" | **No** (variant cut) | — | Not from this project; cluster C would supply it |
| LangGraph, LangChain, RAGAS, ChromaDB, Redis, MySQL, vLLM | **Not in this repo** | — | Must rest on the other experiences; not checked here |

---

## 9. One narrative per role

- **FDE:** "I built a monitoring platform, then found out how little I knew about whether it fit anyone. I interviewed practitioners, rewrote the requirements, and tested whether strangers could integrate with it. The most useful thing I found was a mapping that validated perfectly and was wrong in every record, and I built the checks that catch it."
- **AI Engineer:** "I measure before I claim. My first LLM component had a guarantee that was true by construction and a headline accuracy that did not survive a constant-guess baseline. I rebuilt the task around what can be verified, compared an agent with a graph algorithm at equal budget, and adopted whichever won."
- **SDE:** "My pipeline matched batch bit for bit and survived every fault I injected, and I still could not explain its tail latency. I built a model that predicts it per record, found the number on my resume was a replay artifact, and fixed the design and the claim."

Each of these is conditional on doing the work. Until then, the honest version of each is the first sentence only.
