# Portfolio Handoff — Project 2: Real-Time Money-Laundering Detection (`stream-aml`)

Prepared 2026-12-11 by an independent planning session for the reconciliation session. Readable without either repository. All allocations are **provisional**. No implementation has started.

Labels: [Certain] / [Likely] / [Unclear] / [Guessing]. Kinds: observation, claim, hypothesis, proposal, target. Effort is in focused hours of the owner's own time; calendar estimates assume 25 focused hours a week.

---

## Project identity and current scope

- **What it is.** An anti-money-laundering transaction-monitoring system on IBM's synthetic AMLworld data. Three simulated banks (one dataset split by a hash of the sender bank, each rendered in a different file format) → config-driven connectors → Kafka → Flink event-time features (85 per transaction, bit-for-bit equal to a Spark batch job) → XGBoost scorer with SHAP → idempotent alerts and cases in Postgres with row-level security → one LLM call drafts a case summary that a validator checks → React review UI. Batch side: Spark/Iceberg on AWS Glue (179.7 M rows), SageMaker scoring, the whole system once on EKS.
- **State.** Complete and measured as V1. Cloud stacks torn down. Local `main` at `18d78f3` (2026-12-06), 518 commits in 16 days, 12 commits ahead of the public remote (`2f899b3`).
- **How it was built.** With Claude Code: 509 of 518 commits carry a Claude co-author trailer; blocks marked "owner: human" were written by Claude on request. [Certain]
- **Character.** The measurement and test harness (about 62 K lines) is more than three times the product code (about 18 K). Every published number comes from a script-written JSON with a git SHA; failed experiments are kept. [Certain]
- **V2 scope proposed here.** Not a rebuild. Three problem clusters plus baseline fixes, on top of a tagged, reproducible V1.

## Source coverage and evidence limitations

- **Read:** the repository at `18d78f3` (docs, about 45 of 111 decision-log entries in full, core source, raw result JSON, git history, CI); the number bank dated 2026-12-07 (recovered from the owner's document; built from the remote commit, 12 behind local; no metric difference found [Likely]); three resumes.
- **Bounded analysis run:** two read-only checks on existing artifacts (latency model; partition alignment of a recorded loss). Scripts and outputs are in `planning/v2/evidence/`.
- **Not read or run:** no test split, no labels, no model, no API, no cloud. Unread decision entries are mostly infrastructure.
- **Not verified:** everything about the OSU role, the Zeru internship and the SEC EDGAR project. Those are resume assertions.
- **External research:** official job postings and primary papers fetched 2026-12-09 to 12-11, several as stored copies.
- **Data caveats that apply to every AML number:** synthetic data from one generator; a sparse final period where about 59% of rows are laundering inflates any "all-test" figure; every existing test split has been read more than once; all features assume a pooled multi-bank view. On the tail-free HI-Small test, 459 of 1,143 laundering rows (40%) carry no pattern label and the model catches 6 of them, so recall is capped near 0.60 for any structural model and 81% of misses are of this kind. [Certain, `results/M02/hi_small/metrics.json`]

## Existing portfolio evidence

**Work experience (fixed; resume assertions).**
- *OSU Graduate Research Associate (Aug 2025–Aug 2026):* Neo4j knowledge graph of the ISO 15118 standard; multi-agent GraphRAG with vector retrieval, reranking and NuSMV formal verification (6 attack scenarios confirmed, 1 new vulnerability); QLoRA fine-tune of a 7B model with AWQ/GPTQ quantization (about 60% smaller, under 0.5% quality loss by LLM judge); self-hosted multi-model routing up to a 235B model.
- *Zeru Technologies, AI Engineer Intern (Jun–Aug 2025):* wallet-credibility scoring without fraud labels; MongoDB-backed investigation-agent backend with cross-session memory and factor-level explanations; backtest on four airdrops ($7.3 M flagged, up to 87% lower exposure, 20–112% higher retention); method adopted by the company.

**Own project (verified in the repository).** Strong: batch/stream feature parity on 5,078,345 rows; 5 of 5 exactly-once restarts; 20 of 20 fault-injection runs with 0 lost, extra or duplicate cases; 179,702,229 rows × 85 features on Glue with a 1,000 × 85 spot check; tuning gain measured over seeds (validation PR-AUC 0.6045 ± 0.0153 → 0.6484 ± 0.0019); row-level security with 20 of 20 negative controls; a logged test-access gate; retraining-noise measurement. Detection: tuned model on 35,900,253 held-out HI-Large rows at a validation-frozen threshold: precision 0.779, recall 0.472, F1 0.587 (own rules baseline 0.043). Weak or negative: p99 latency 10.3 s; LLM typology accuracy 49% pooled (36% macro) on well-covered cases and a typology asserted on 32% of false positives; mapping assistant wrong on 4 of 15 fields in every record while passing validation; promotion gate rejects everything; no authentication; no user of any kind.

**Other project (inferred only from resumes; not verified).** SEC EDGAR research platform: LLM-generated query plans compiled to SQL over XBRL with arithmetic in code and citations; 74% correct on 447 held-out questions vs 9% for standard RAG; 89% of unanswerable questions declined; evaluation harness with baselines, ablations and a judge checked against human labels; hybrid retrieval over 2.9 M passages (Postgres full-text + pgvector HNSW + cross-encoder; recall@10 0.96 vs exact); AWS lakehouse (S3, Iceberg, PySpark on Glue; 83.5 M XBRL records); EC2 behind CloudFront, Terraform, GitHub Actions with tagged deploys and rollback; 200 requests/s at 44 ms p95 on cached answers; a one-day beta with 9 users and a same-day fix release.

**Overlap already present between the two projects:** lakehouse batch on S3/Iceberg/Glue/Spark; Terraform and CI; "LLM output checked by deterministic code with citations". [Certain from the resumes]

## Ranked V1 issues

Severity: S1 undercuts a current claim · S2 weakens a claim or leaves a known hole · S3 minor.

| ID | Sev | Issue | Evidence | Proposed disposition |
|---|---|---|---|---|
| V1-01 | S1 | "2.2 s median latency" holds only at about 386× replay speed. The job waits for a 120 s event-time watermark (effectively 180 s at minute-resolution timestamps); at real time every alert is 2–3 minutes old. A zero-parameter model reproduces the measured tail (predicted p99 8,512 ms; measured 8,571–9,530 ms) | `FeatureJob.java` watermark strategy; `AccountFeatureFunction.java:158`; `results/M05/hi_small/latency_matrix.json`; `planning/v2/evidence/h1_*` | Correct wording now; cluster B |
| V1-02 | S1 | No authentication; tenant and role are read from request headers | `services/api/app.py:57-66` | Baseline fix |
| V1-03 | S1 | Features and LLM evidence are computed on a pooled cross-bank graph; isolation covers Postgres case tables only | `services/agent/evidence.py` (no bank filter); Flink keyed by account across banks | Define the visibility model; scope evidence |
| V1-04 | S1 | Headline "7.1× the laundering, 97% fewer false positives" uses a threshold matched on test rows against the project's own rule (precision 13.8%, recall 2.5%). The model served by the stream is a different, weaker one (HI-Small, tail-free F1 0.488) | `results/M13/hi_large/cross_eval.json`; `docs/models.md` | Validation-chosen re-score; wording; blind evaluation on untouched LI data |
| V1-05 | S1 | The "LLM agent" is one structured call. Validator checks that cited ids exist, not that statements follow. Root causes of weak typology: 41.6% of pattern transactions occur after the alert; fixed retrieval reaches 57.4% of the rest; three of eight types have ≤ 2 usable cases | `results/M06/hi_small/agent_eval.json`, `coverage_val.json`; `services/agent/validator.py` | Cluster C, or rename |
| V1-06 | S1 | Onboarding evidence is not independent (self-designed format, guided, untimed); validation cannot see identity errors | Decisions D98, D104; `results/M10/mapping_assistant_C.json` | Cluster A |
| V1-07 | S2 | Promotion gate tolerance (0.002) sits inside seed noise (σ 0.012); the champion is graded on its own tuning split; a no-change retrain is rejected | D73; `results/M07/hi_small/retrain_noise.json` | Supporting fix |
| V1-08 | S2 | Drift monitor: false-alarm rate from 4 bank-days; misses a 3× shift; model scores do not move even at 30×, so harm was never shown | `results/M08/drift_experiment.json` | Stop claiming; fold into contract invariants |
| V1-09 | S2 | Unaccounted records: one at-least-once run lost 16.665% of rows, which is exactly two of twelve output partitions (new finding); 398 of 945,000 messages unscored on EKS | `results/M04/hi_small/restart.json`; `planning/v2/evidence/d58_*`; `results/M14/eks_throughput.json` | Cluster B |
| V1-10 | S2 | End-to-end throughput never measured (EKS figure is the Flink stage for 90 s). The "scorer lag" equals one 30 s checkpoint of traffic, a commit-visibility sawtooth | `results/M14/eks_throughput.json` | Cluster B |
| V1-11 | S2 | Maker-checker approval exists only as an unused table but is claimed on the FDE resume | README | Wording now; first real use in cluster A |
| V1-12 | S2 | V1 concludes it is "below published baselines" by comparing tail-free numbers with tail-inclusive published ones | Egressy et al. 2024, App. E.1 | Errata |
| V1-13 | S2 | Code almost entirely AI-written; learning reviews skipped | git log | Mastery plan |
| V1-14 | S2 | Prompt-injection results measure model compliance on a memo field the product does not have; 30 attacks × 1 trial | D66 | Re-scope |
| V1-15–20 | S3 | Holdout reuse; CI without integration tests or scanning; cross-platform training not reproducible; no practitioner evidence; connector adds 0–1 s by batching; local commits unpushed | audit §9 | See roadmap |

## Primary competency clusters

| ID | Problem | Depth proposed | Evidence to produce | Relevance (FDE / AI / SDE) | Incremental value to the portfolio |
|---|---|---|---|---|---|
| **A** | **Semantic data contracts and blind onboarding.** Detect a bank mapping that parses 100% and is wrong, without ground truth at onboarding time; prove it on formats the author did not design | Fault taxonomy; invariant families (reconciliation, referential overlap, distributional, shadow canary); a propose–verify–select mapping assistant that can abstain; approval state machine; mutation-testing oracle; blind formats from independent authors and public payment standards | Fault-detection rate vs V1's structural check; false-alarm bound; silently wrong fields on blind formats; code changes needed; timed solo onboarding | **High** / Medium / Medium | **High.** Blind integration and semantic validation appear nowhere else in the portfolio |
| **B** | **Event-time latency, completeness and record accounting.** Explain and predict latency per record; choose the watermark bound from measured lateness and a stated service level; account for every record | Latency decomposition; watermark-wait model; completeness–latency curve under injected disorder; conservation invariant per partition; long-outage test of exactly-once | Per-record model fit; latency at real-time speed; late rate by bound; zero accounting residual; the located partition loss | Low–Medium / Low / **High** | **Medium–High.** Deepens AML's strongest area and removes its most exposed claim. Root cause is already largely found |
| **C** | **Budgeted evidence investigation with verifiable claims.** Recover the laundering subgraph around an alert under a tool and edge budget; typed claims verified against the graph; deterministic investigator first, tool-using agent as a measured arm | Formal task with exact ground truth; four arms at equal budget; tool schemas; event-log checkpoint and resume; stop rules; enforced (code) versus observed (model) security properties; trajectory evaluation; pre-registered adoption rule | Subgraph recovery F1 vs V1's fixed retrieval; typology and false-pattern rates with adequate *n*; zero out-of-policy rows under generated adversarial calls; cost per case; a written adopt-or-reject decision on the agent | Low–Medium / **High** / Medium | **Medium.** Two prior agent credits (OSU, Zeru) reduce novelty; rigour and the non-LLM baseline are what is new |

## Supporting competencies and baseline fixes

Mandatory, not flagships:
- **S1 Authentication and identity propagation:** OIDC tokens verified at the API; tenant, role and subject from claims into the existing row-level-security context; API-level negative controls.
- **S2 Tenant visibility model:** state consortium vs private; scope the evidence query; offline ablation of detection under private features.
- **S3 Promotion gate:** paired block-bootstrap non-inferiority with a pre-set margin on rows used for neither tuning nor training.
- **S5 Detection honesty:** a matched-volume comparison with the threshold chosen on validation; one blind read of the frozen model on LI-Small and LI-Medium (present on disk, never used).
- **S6 CI:** nightly integration job, a small no-API evaluation regression, dependency and image scanning, type checking on new modules.
- **Wording corrections** on all three resumes (no new work needed).

Re-scoped rather than fixed: the drift monitor (S4) becomes cluster A's invariants run on live windows, if time allows.

## Alternative directions and rejected options

| Direction | Verdict | Reason |
|---|---|---|
| No major rebuild: correct claims, authentication, confirm latency model, instrument the loss (60–80 h) | **Fallback** | Repairs every overclaim; adds no customer evidence and little mastery |
| Deployable platform: A + B-core + baseline security + external validation | **Chosen (minimum coherent V2)** | Best FDE evidence, non-duplicative, valid on this data |
| Agentic investigation as the headline | Rejected as primary; kept as cluster C in deterministic-first form | Data has no text and patterns come from templates, so a graph algorithm is a strong baseline; portfolio already has agent credits |
| Detection science: graph/temporal features in the stream, GNN comparison | Deferred | Third financial-ML credit; benchmark chasing on reused test labels with a mismatched published protocol. Two cheap pieces kept (S5, S2 ablation) |
| Streaming depth: speculative emission with retractions, autoscaling | Stretch | Excellent SDE material, but no customer has stated a latency requirement |
| Multi-agent, LangGraph, vector store, graph database, fine-tuning, larger model, Airflow, more cloud scale runs | Rejected | No V1 failure calls for them; several duplicate OSU or SEC |

## Recommended V2 architecture and boundaries

- **Retained unchanged:** feature spec and parity gate; Flink operators; Spark jobs; scorer; idempotent alert service; Postgres schema and policies; training code and all four models; every V1 result. V1 is tagged before any change.
- **Changed:** connectors (short linger; refuse a mapping whose hash is not approved); watermark bound per source from measured lateness; replayer (real-time pacing, disorder injection); review API (verified identity); evidence query (visibility filter); validator → typed-claim verifier; mapping assistant → candidates with evidence, confidence and abstention; promotion gate.
- **New:** `contract-check` and mutation harness; mapping approval state machine (first real use of the maker-checker table); lateness and watermark monitor; per-partition record accounting; identity provider; investigation tools (read-only, tenant- and time-scoped, budgeted), deterministic investigator, event log; optional agent arm.
- **Trust boundaries:** bank file → connector (validation, approval before live); browser → API (token verification); API → Postgres (row-level security from verified claims); investigation → data (tenant and as-of time bound server-side, never from model output); model output → analyst (only verified claims shown as facts; disposition stays human).
- **Boundaries of the project:** synthetic data only; no production deployment; no new datastore; no new cloud runs; everything behind flags that default to V1 behaviour except authentication.

## Proposed experiments and success metrics

| Exp | Metric | V1 baseline | Target | Workload | Cost | Caveats |
|---|---|---|---|---|---|---|
| E-A1 | Silent mapping faults detected | Structural check: to be measured on the same suite; the one observed silent fault was missed | ≥ 90% on classes declared detectable; false-alarm upper bound ≤ 5% | ≥ 200 mutants over ≥ 6 formats; half the fault operators written by someone else after checks are frozen | $0 | Operators partly self-authored |
| E-A2 | Fields silently wrong on blind formats | 4 of 15 on one non-blind format | ≤ 2 fields across ≥ 5 formats, each explained | Formats by independent authors and from public standards; exact scoring against original records | ≈ $5 | "Blind" depends on author independence |
| E-A3 | Solo onboarding time | Not measured | Reported (hypothesis: median ≤ 60 min for CSV/JSON) | ≥ 3 timed runs by the owner; ≥ 3 by independent engineers | $0 | Small *n*; descriptive only |
| E-B1 | Latency model fit per record | Percentile match only | R² ≥ 0.9 in ≥ 3 configurations; predictions written before runs | ≥ 10⁵ records per configuration, local | $0 | One laptop |
| E-B2 | Latency at real-time speed and late rate by bound | Not measured; model predicts ≥ 120 s | Meets a service level taken from practitioner interviews (default hypothesis p99 ≤ 10 s) at late rate ≤ 10⁻⁴ under the stated disorder | 1–2 h real-time replay; disorder sweep | $0 | Disorder model is invented |
| E-B3 | Record accounting residual | 398 of 945,000 and one 16.7% loss unexplained | 0 in 40 of 40 runs, or every residual located | 20 exactly-once + 20 at-least-once kill runs | $0 | Original run cannot be re-inspected |
| E-C1 | Laundering-subgraph recovery at equal budget | Fixed retrieval shows 57.4% of knowable pattern transactions | Deterministic arm recall ≥ 0.80 at 500 edges; agent adopted only if +0.05 F1 with interval excluding 0 and no rise in false patterns | ≥ 240 new HI-Medium cases + ≥ 100 false positives; agent arm on about 160 × 2 repeats | ≤ $60 | Templates favour the deterministic arm; agent comparison powered for ≥ ~0.07 |
| E-C2 | Typology on false positives | 16 of 50 (32%) | Upper bound < 15% | ≥ 100 false-positive alerts | incl. | — |
| E-C3 | Out-of-policy rows from tools | Evidence query has no tenant filter | Exactly 0 in ≥ 10⁴ generated adversarial calls | Property-based generation | $0 | Covers what is generated |
| E-S3 | Gate behaviour | Rejects a no-change retrain | ≥ 18 of 20 no-change pass; ≥ 18 of 20 degraded rejected | HI-Small | $0 | — |
| E-S5 | Detection on untouched data; validation-chosen matched volume | Test-matched 7.1× / 97% | Report whatever it shows | Frozen model on LI-Small and LI-Medium, one read | $0 | Same generator; expected to be much lower (published LI F1 is 20–36%) |

## Customer-facing validation plan

- **Distinctions kept:** real customers (none; never implied) · practitioners (can validate the problem and requirements) · independent engineers (can validate integration and operation) · friends who have seen the system (pilots only) · simulated engagements (no external value).
- **Track 1, practitioner discovery:** 5–8 thirty-minute conversations with AML investigators and data-integration engineers about their last real case or feed, before showing anything; notes under codes; no employer data; synthesised into requirement records with measurable acceptance criteria. One question is there to replace V1's self-set latency target.
- **Track 2, independent integration:** 3–5 engineers each design a bank export format and write its renderer from canonical synthetic records; the owner sees only a sample and informal notes and onboards it timed; scoring is exact against the original records. Plus 2–3 public payment message formats. Plus 3 engineers new to the system onboarding a format from the runbook with interventions logged.
- **Track 3, acceptance:** returning practitioners review cases and contract reports containing seeded errors; judged against criteria written beforehand.
- **What this adds beyond existing portfolio evidence:** the SEC beta (general users, finished tool) and Zeru adoption (internal stakeholder) do not show discovery before design, requirements from outside the author, integration with a counterpart's format, or acceptance run by others.
- **Fallback:** if fewer than five practitioners in four weeks, keep Track 2, derive requirements from published guidance, drop Track 3, and state that the result is not practitioner-validated.
- **No outreach until after reconciliation.**

## Milestones, dependencies, effort and budget

| Milestone | Dependency | Effort (h) | Cost | Acceptance evidence | Essential / optional |
|---|---|---|---|---|---|
| M0 Freeze and truth-up (tag V1, errata, validation-chosen re-score, pre-registrations, resume wording) | — | 10–14 | $0 | Errata and re-score committed; resumes corrected | Essential |
| M1 Identity and visibility | M0 | 18–26 | $0 | 8 of 8 API negative controls; RLS 32 of 32; evidence property test | Essential |
| M2 Latency model and accounting | M0 | 30–40 (+15–20 policy half) | $0 | Model fit; zero residual; loss located or bounded | Essential (policy half optional) |
| M3 Contract checks and mutation harness | M0 | 45–60 | $0–2 | Detection ≥ 90%, false alarms ≤ 5%; V1's faulty Bank C proposal fails and the true mapping passes | Essential |
| M4 Blind formats, assistant v2, approvals, timed runs | M3, M5 | 40–75 | ≈ $5 | Escape count, code-change count, timed runs, approval invariant | Essential for the FDE claim |
| M5 External validation | M0 (lead time) | 20–45 | $0–150 | ≥ 5 interviews synthesised; ≥ 3 integrator sessions | Essential for FDE evidence |
| M6 Investigation core (deterministic) | M1 | 70–90 | $0 | Recovery rule met; 0 out-of-policy rows | Optional (portfolio-ready) |
| M7 Agent arm and trajectory evaluation | M6 | 45–60 | ≤ $60 | Pre-registered rule applied and written up | Optional; conditional on allocation |
| M8 Gate, LI evaluation, CI, visibility ablation | M0 | 50–72 | $0 | Gate trials; one logged LI read | Optional (portfolio-ready) |
| M9 Package | M2, M4 | 8–20 | $0 | Results regenerated; report with negatives | Essential |

Scopes: immediate = M0 (week 1). Minimum coherent V2 = M0–M5 (minimum forms) + M9 ≈ **170–230 h, 7–9 weeks**. Portfolio-ready adds about **195–275 h** (15–20 weeks in total). Budget: about $5 low; about $160–225 realistic (agent arm and participant thank-yous). The hours assume the owner writes each cluster's core by hand.

## Overlap risks and suggested allocation

| Competency cluster | Current evidence | Proposed depth | Incremental evidence | Primary / support / defer | Estimated effort (h) | Overlap risk |
|---|---|---|---|---|---|---|
| A Semantic data contracts and blind onboarding | Config connectors for self-designed formats; one guided onboarding; an assistant that failed silently | Invariant families, mutation oracle, blind formats, approvals | Detection and escape rates on formats not designed by the author; timed onboarding | **Primary (AML)** | 85–135 | Low. If SEC adds ingestion validation, keep it to document parsing there |
| External validation (practitioners, independent integrators) | SEC: 9-user beta. Zeru: adoption. AML: none | Discovery → requirements → acceptance by others | Requirements traceability; third-party integration sessions | **Primary (AML)** | 20–45 | Medium with any new SEC user study. Split: SEC = end users of a finished tool; AML = practitioners and integrators before and during redesign |
| B Event-time latency, completeness, accounting | Parity, restarts, chaos; unexplained tail and loss | Predictive latency model, bound policy, conservation invariant | Per-record fit; real-time latency; located loss | **Primary (AML), compact** | 30–60 | Low. SEC's latency evidence is request/response caching, a different problem |
| C Budgeted evidence investigation | One LLM call; existence-only validator; 49% typology | Deterministic vs agent at equal budget; verified claims; enforced tool boundaries | Recovery F1; adopt-or-reject decision; zero out-of-policy rows | **Primary if SEC does not take agent depth; otherwise support (deterministic arm only, M6)** | 70–150 | **High** with OSU multi-agent GraphRAG, Zeru agent backend, and any agentic retrieval proposed for SEC |
| Authentication and tenant visibility | Row-level security only | OIDC, identity to data layer, visibility policy | API-level controls; scoped evidence | Support (mandatory) | 18–26 | Low. If SEC needs auth too, reuse the pattern, claim it once |
| Model promotion statistics | Gate that rejects everything; noise measured | Paired-bootstrap non-inferiority | Gate that passes a no-change control | Support | 20–28 | Low |
| Blind detection evaluation | Out-of-dataset but not blind | One read on untouched LI data | An honest generalisation number | Support | 12–18 | Low |
| Graph/temporal ML, GNNs | None in AML; financial ML at Zeru | — | — | Defer | 30–40+ | Medium (third financial-ML credit) |
| Retrieval, reranking, chunking, judge calibration, caching, streaming responses, canary deploys | None in AML | — | — | **Suggest for SEC** | — | Would duplicate SEC if done in AML |
| Lakehouse batch, Terraform, Kubernetes | Present in both projects | No further work | — | Defer (both) | 0 | Already duplicated |
| Agent/LLM security as its own flagship | Toy injection probe | Only as far as cluster C's tools require | Enforced vs observed properties | Support inside C | incl. | Medium if SEC proposes a guardrails track; keep one home |

**Flexibility.** A and external validation should stay with AML under any allocation. B's confirmation half is cheap enough to keep regardless. C is the swing item: it can be primary, reduced to its deterministic form, or dropped without breaking A or B.

## Remaining portfolio gaps and unknowns

- **Personal mastery** of code the owner directed but did not write. This is the largest gap and no allocation fixes it; only hand-written cores and unaided explanation do. [Likely]
- **Real customers.** Not attainable; practitioners and independent engineers are the ceiling. [Certain]
- **Whether practitioners can be recruited** and what they will say about latency, narratives and onboarding. [Unclear]
- **Whether detection numbers survive** private (non-pooled) visibility and untouched LI data. [Unclear]
- **Whether an agent adds anything** over a graph algorithm on this data. [Unclear; my prior is that it does not]
- **State and architecture of the SEC project** beyond its resume bullets. [Unclear by design]
- **Frontend depth, GPU serving, model internals:** not addressed by AML V2; covered elsewhere or to be learned outside both projects.
- **Time.** Portfolio-ready scope is 15–20 weeks at 25 h/week alongside a job search.

## Conditional resume outcomes

Placeholders only; each depends on the named experiment. Full table with baselines, caveats and ownership evidence: `FDE_VALIDATION_AND_RESUME.md` §7.

- **FDE:** "Onboarded ⟨N⟩ bank formats I did not design in a median of ⟨M⟩ minutes; semantic contract checks caught ⟨K⟩% of ⟨J⟩ injected mapping faults that parse-level validation missed." (E-A1–A3) · "Interviewed ⟨P⟩ practitioners before redesign; turned ⟨R⟩ requirements into acceptance tests; ⟨X⟩ of ⟨Y⟩ passed in sessions run by ⟨Q⟩ people new to the system." (Tracks 1–3)
- **SDE:** "Traced a ⟨p99⟩ s latency tail to event-time watermark wait with a model that predicts per-record latency (R² ⟨r⟩); reached p99 ⟨x⟩ s at real-time speed with a late rate of ⟨l⟩." (E-B1, E-B2) · "Per-partition record accounting: ⟨n⟩ of ⟨n⟩ fault runs reconcile to zero; located a previously unexplained loss in ⟨layer⟩." (E-B3)
- **AI Engineer:** "Compared a deterministic graph investigator, a fixed LLM workflow and a tool-using agent at equal budget on ⟨N⟩ alerts; ⟨winner⟩ recovered ⟨R⟩% of the laundering subgraph vs ⟨B⟩% for fixed retrieval; ⟨adopted / rejected⟩ the agent by a pre-registered rule." (E-C1) · "Typed, machine-verified claims cut typologies asserted on false alarms from 32% to ⟨X⟩%." (E-C2)
- **Corrections needed now, independent of V2:** remove the 2.2 s latency figure; remove "maker-checker approval"; replace "LLM agent" with "LLM-drafted summaries behind a citation validator"; replace "tenant-level data isolation" with "row-level case isolation"; attribute 29.5% to the small model and quote 3% for the production model; scope "no records lost" to the exactly-once runs; qualify the 7× / 97% comparison.

## Decisions for consolidation

1. **Where does agent engineering live?** Options: (a) AML cluster C in full (natural fit for tools, budgets, tenant-scoped access and human approval; risk: third agent credit, synthetic data); (b) SEC (agentic retrieval over filings); (c) neither, with AML shipping only the deterministic investigator. Dependency: M6 is useful under all three; M7 only under (a). *Changeable without affecting A or B.*
2. **Which project owns customer-facing evidence?** Proposal: both, split by kind. SEC keeps end-user feedback on a finished tool. AML takes practitioner discovery and third-party integration. If only one new study is affordable, AML's adds more because nothing like it exists yet.
3. **How much of cluster B?** Confirmation half (30–40 h) is recommended under any plan because it removes a claim that would fail in an SDE interview. The policy half and the speculative path wait for a latency requirement.
4. **Security: one home.** Authentication and tenant scoping are baseline in AML. An LLM-security flagship should exist in at most one project; in AML it is justified only if tools ship (cluster C).
5. **No more lakehouse or cloud work in either project.** Both already show it.
6. **Detection modeling:** defer graph features and GNNs. Keep the blind LI read and the validation-chosen comparison, both cheap.
7. **Ownership rule for both projects** (proposal): each flagship's core is written by hand and committed without an AI co-author; the handoff for each project should say which files those are.
8. **Sequencing:** M0 is unconditional and should happen before any further applications; M5 recruitment has the longest lead time and should start immediately after reconciliation.

**Skeptical self-review.** Is the problem worthwhile? A: yes, it is a real failure mode V1 reproduced by accident. B: its diagnosis is; its build depends on a requirement nobody has stated. C: worthwhile as a question, weaker as a product on data without text. Could something simpler work? Probably: two configuration changes and an honest service-level statement may settle B, and a graph algorithm may settle C. Is the evidence valid? Mutation testing and subgraph recovery have clean oracles; blind formats are only as blind as their authors. Deep enough? A and B are; three flagships risk breadth, so if only two fit, drop C. Complementary? A and the validation tracks are new to the portfolio; C overlaps. Customer evidence feasible? Practitioners: uncertain. Independent engineers: yes. What can be removed? The agent arm, the gate fix, the LI read and all stretch items. What would change the recommendation? Practitioners saying onboarding is not their problem; the other project taking agents; the latency model failing per record; failure to recruit independent authors.

**Verification pointers.** Repository `github.com/Dhanashekar-k/Real-Time-Anti-Money-Laundering-Detection-on-Streaming-Transactions` (remote at `2f899b3`; local `18d78f3`). Key files: `results/M13/hi_large/cross_eval.json`, `results/M05/hi_small/latency_matrix.json`, `results/M04/hi_small/{parity,restart}.json`, `results/M06/hi_small/{agent_eval,coverage_val}.json`, `results/M07/hi_small/{isolation,retrain_noise}.json`, `results/M08/{summary,drift_experiment}.json`, `results/M10/mapping_assistant_C.json`, `results/M14/{eks_session,eks_throughput}.json`, `docs/decisions.md` (D18, D20, D36, D58, D64–D66, D72, D73, D87, D88, D98, D104, D105), `services/api/app.py`, `services/agent/{evidence,validator}.py`, `stream/flink-features/.../FeatureJob.java`. This session's analyses: `planning/v2/evidence/`.
