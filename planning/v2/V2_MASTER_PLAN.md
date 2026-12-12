# V2 Master Plan — Real-Time Money-Laundering Detection (`stream-aml`)

Planning date: 2026-12-11. Status: **proposal for cross-project review. Nothing here is implemented, and no implementation should start before that review.**
Companion files: `V1_EVIDENCE_AUDIT.md` (evidence), `V2_EVALUATION_AND_ROADMAP.md` (metrics, milestones), `FDE_VALIDATION_AND_RESUME.md`, `PORTFOLIO_HANDOFF.md`.

Labels: [Certain] / [Likely] / [Unclear] / [Guessing]. Statement kinds: observation, claim, hypothesis, proposal, target.

---

## 0. The decision in one page

**Uncomfortable truths first.**
- V1 is a well-measured system whose resume bullets claim more than it measured. Fix the wording before sending another application; that costs hours, not weeks (list in `FDE_VALIDATION_AND_RESUME.md` §5).
- V1 proves that an AI coding tool, well directed, can build a correct streaming pipeline. It does not yet prove that *you* can. 509 of 518 commits are AI co-authored and the learning reviews were skipped. V2 is worth doing only if you write the hard parts yourself.
- V1 has no customer. Its banks, its analysts, its onboarding and its latency target were all invented by its author. For an FDE role that is the central gap, and more engineering does not close it.

**Recommendation (provisional, for the reconciliation session to revise).**

| | Cluster | Role it serves most | Allocation |
|---|---|---|---|
| A | **Semantic data contracts and blind onboarding** — detect a mapping that parses cleanly and is wrong, and prove it on formats you did not design | FDE | Primary |
| B | **Event-time latency, completeness and record accounting** — turn the open latency and loss questions into a validated model and an honest service-level statement | SDE | Primary, compact |
| C | **Budgeted evidence investigation with verifiable claims** — recover the laundering subgraph around an alert; deterministic baseline first, tool-using agent only as a measured arm | AI Engineer | Primary if the other project does not take agent depth; otherwise support (deterministic variant only) |
| — | Baseline fixes: authentication and identity propagation, tenant visibility model, statistical promotion gate, honest detection re-scores, CI hardening | all | Mandatory, not flagships |

**Minimum coherent V2:** baseline fixes + A + the confirmation half of B. **Portfolio-ready:** add C's deterministic core and comparison. **Stretch:** speculative low-latency path, agent arm at scale, graph features.

**Fallback if time or recruitment fails:** the no-rebuild option (§4, Alt 0) plus the confirmation half of B. It repairs every overclaim and resolves two open root causes for roughly 60–80 focused hours, and it adds no customer evidence.

**What would reverse this:** practitioner interviews showing onboarding is not a pain and investigation narrative is (swap A and C); the other project being assigned agent engineering (C drops to its deterministic form); the latency model failing a per-record test (B reverts to investigation); inability to recruit independent schema authors or integrators (A keeps its engineering value and loses most of its FDE value).

---

## 1. Portfolio context

One portfolio, three resumes. Evidence strength is as the resumes state it; only the AML repository was verified.

| Capability | OSU research role | Zeru internship | SEC EDGAR project (resume only) | AML V1 (verified) | Where V2 adds marginal value |
|---|---|---|---|---|---|
| Multi-agent orchestration | Multi-agent GraphRAG with formal verification | Investigation-agent backend | LLM planning, not an agent loop | One structured call; tool variant cut | A production-style tool loop with budgets, checkpoints and trajectory evaluation is not shown anywhere; **but two prior agent credits lower its novelty** |
| Knowledge graphs, GraphRAG | Neo4j graph of ISO 15118 | — | — | — | Covered. Do not add a graph database |
| Formal verification | NuSMV | — | — | — | Covered. Cluster C's deterministic claim verifier is a light echo, not a repeat |
| Fine-tuning, quantization, serving, routing | QLoRA, AWQ/GPTQ, self-hosted routing | — | — | — | Covered. Out of scope |
| Agent memory | — | Cross-session case memory | — | — | Covered. Cluster C needs checkpoint/resume, not long-term memory |
| Financial ML | — | Weak-label wallet scoring, backtest | — | XGBoost, Optuna, SHAP | Covered twice. More modeling is low marginal value |
| Structured planning with deterministic execution and citations | — | — | Query plans → SQL, arithmetic in code | Citation validator | Covered by SEC. **Do not make "LLM proposes, code verifies" the AML headline again** |
| Hybrid retrieval, reranking, recall tuning | Vector retrieval, reranking | — | FTS + pgvector HNSW + cross-encoder | — | Covered. No vector store in AML |
| LLM evaluation harness | LLM-as-judge | — | Baselines, ablations, calibrated judge | Statistical evals with intervals | Covered. AML's addition is trajectory and tool-call evaluation |
| User feedback | — | Method adopted by the company | 1-day beta, 9 users, same-day fix | **None** | Practitioner discovery, requirements traceability, independent integration and acceptance: **not shown anywhere** |
| Streaming and correctness | — | — | — | Strong (parity, restarts, chaos) | Latency reasoning, capacity and accounting are the unfinished half |
| Lakehouse batch (S3, Iceberg, Glue, Spark) | — | — | Yes | Yes | **Duplicated.** No further investment |
| Cloud, IaC, CI/CD | — | — | EC2, Terraform, tagged deploys with rollback | EKS, Helm, Terraform | Duplicated. No further cloud runs |
| Data integration under ambiguity | — | Per-protocol feature engineering | Ingestion of filings | Config connectors for self-designed formats | **Blind integration with semantic validation is not shown anywhere** |
| Multi-tenant security, authentication | — | — | Unknown | RLS only | Gap; baseline |
| MLOps lifecycle | — | — | — | Gate that rejects everything | Gap; supporting fix |

Reading: the portfolio is already wide. Its thin spots are (1) evidence that someone other than the author needed, used or integrated with anything, (2) security fundamentals, (3) depth the author can personally defend. Cluster A addresses (1), baseline fixes address (2), and the mastery plan in the roadmap addresses (3). Cluster C is the weakest fit on novelty and the strongest on current market language; that tension is why its allocation is conditional.

---

## 2. What employers ask for

Official postings, fetched 2026-12-09 to 2026-12-11 (several as stored copies; dates shown where the page gave one).

| Posting | Level | What it asks for that bears on this plan | Source |
|---|---|---|---|
| Palantir, Forward Deployed Software Engineer, **New Grad** (Commercial) | Entry; graduation December 2026 or Spring 2027; est. $135–145K | Own projects from the first customer conversation through shipping; build custom applications, LLM workflows and production systems for specific customers; handle data at scale; manage stakeholders from users to executives; 25–50% travel; Python, Java, C++ or TypeScript | https://jobs.lever.co/palantir/e500bcf3-19d8-4d3c-b340-4d76e4a55b40 |
| OpenAI, Forward Deployed Engineer (SF) | **5+ years** including customer-facing work | Own discovery, scoping, design, build and rollout; full-stack code; eval-driven feedback; turn repeated patterns into tools and playbooks; up to 50% travel | https://openai.com/careers/forward-deployed-engineer-(fde)-sf-san-francisco/ |
| Anthropic, Forward Deployed Engineer (Applied AI) | **4+ years** customer-facing; $200–300K | Build production applications inside customer systems; deliver MCP servers, sub-agents and agent skills; evaluation frameworks; customer discovery; financial services listed as a helpful background | https://www.anthropic.com/careers/jobs/4985877008 |
| Scale AI, Forward Deployed Engineer, GenAI | Listed "Junior" on one board; $179–224K | Distributed systems, large-scale data processing, direct customer work | https://job-boards.greenhouse.io/scaleai/jobs/4593571005 |
| Scale AI, Frontier Agent Engineer (FDE) | Not stated | Reliability, observability, latency, retries, fallbacks, graceful degradation; human-in-the-loop workflows | https://job-boards.greenhouse.io/scaleai/jobs/4694861005 |
| Distyl, AI Engineer (**New Graduate**) | Entry | Build LLM-powered systems and simple tool-using agents in a customer-facing setting | https://builtin.com/job/ai-engineer-new-graduate/8167728 (posting later removed) |
| Handshake, Applied AI Engineer | Early career | Build and deploy agents, design and run evals, iterate until results move | https://careers.base10.vc/companies/joinhandshake-com/jobs/79445131-applied-ai-engineer-handshake-ai-enterprise |
| Databricks, Software Engineer, **New Grad**, Distributed Data Systems (2027 start) | Entry; graduating Fall 2026 or Spring 2027; $145–155K | Java or C++; algorithms and data structures; distributed systems; end-to-end project ownership | https://www.databricks.com/company/careers/university-recruiting---engineering/software-engineer---new-grad-distributed-data-systems-2027-start-6865704002 |

What follows from this [Likely]:
- **Entry-level FDE exists** (Palantir, some Scale roles) and screens for ownership from a customer conversation to shipped software, comfort with messy data, and communication. The frontier-lab FDE roles are senior; their postings show the destination, not the entry bar.
- **Applied AI roles** name agents and evals together, and reliability words (retries, fallbacks, human-in-the-loop) more than model training.
- **New-grad SDE** roles screen on fundamentals and one project you can go deep on. A project you cannot explain is a liability.
- No posting asks for a count of technologies.

---

## 3. Using the 244-concept reference selectively

**Selected as primary clusters** (a cluster is a problem, not a framework):
- **A — Semantic data contracts and blind onboarding.** Touches: validation, structured outputs, human approval, fail-closed design, data drift, CI regression, error analysis, config management.
- **B — Event-time latency, completeness and accounting.** Touches: async pipelines, throughput and latency, idempotency, backoff, queues, monitoring, p95/p99, load shedding (considered), blocking calls.
- **C — Budgeted evidence investigation.** Touches: tool design and execution, loops and termination, budgets, checkpoints, human approval, deterministic bypass, validation, trajectory and tool-accuracy evaluation, least privilege, agent authorization, indirect injection, fail-closed.

**Mandatory baseline, not flagships:** JWT/OAuth2 authentication and identity propagation; retrieval access control for evidence; audit; least privilege for service roles; eval gate and integration tests in CI; dependency and image scanning; model promotion statistics.

**Already covered by work experience; do not repeat here:** GraphRAG, formal verification, LoRA/QLoRA, quantization, vLLM serving and routing, long-term agent memory, weak-label financial ML.

**Better homes in the other project (suggestions only; that session decides):** chunking, embeddings, hybrid search, reranking, HyDE, contextual retrieval, recall@k/MRR/nDCG, judge calibration, semantic and prefix caching, TTFT and streaming responses, rate limits, canary or blue-green deploys of a user-facing service, prompt versioning.

**Learn outside either project:** transformer internals, attention, KV cache, speculative decoding, PagedAttention, continuous batching, A2A. They are interview knowledge, not project features.

**Considered and declined for AML:** multi-agent orchestration, LangGraph, a vector store, a graph database, fine-tuning, a larger model, Airflow, more Kubernetes work. MCP is declined as a goal and allowed as a thin optional wrapper around cluster C's tool API if the comparison justifies tools at all.

---

## 4. Alternatives

Ordinal scores (H / M / L). FDE weight is highest, but a direction that is not technically valid on this data is rejected regardless of resume appeal.

| | Direction | FDE evidence | AI Eng evidence | SDE evidence | Technical validity on this data | Non-duplication | Customer relevance | Effort | Spend | Mastery value | Main risk |
|---|---|---|---|---|---|---|---|---|---|---|---|
| Alt 0 | **No major rebuild.** Correct wording, leakage-free re-scores, authentication, confirm the latency model, instrument the at-least-once loss | L | L | M | H | — | L | L (60–80 h) | $0 | M | Leaves the FDE and ownership gaps open |
| Alt 1 | **Deployable platform.** Clusters A + B-core + baseline security + external validation | **H** | M | H | H | **H** | **H** | M–H | ≈ $5 | H | Recruiting independent authors and integrators |
| Alt 2 | **Agentic investigation.** Tool-using agent, secure execution, trajectory evals | L–M | **H** | M | M (synthetic templates favour deterministic miners; no free text, KYC or memos) | M (two prior agent credits) | M | H | $30–80 | H | Agent adds nothing over a graph algorithm; becomes "another agent demo" |
| Alt 3 | **Detection science.** Graph/temporal features in the stream, GNN comparison, pooled-vs-private ablation, blind LI evaluation | L | M | M | M (one generator; every test split reused; benchmark chasing) | L (financial ML already shown twice) | M | H | $0–40 | M | An F1 gain that reflects the generator's pattern library |
| Alt 4 | **Streaming depth.** Speculative emission with retractions, end-to-end capacity, autoscaling | L | L | **H** | H | H | M (no stated latency requirement) | H | $0–15 | H | Optimising a target no customer set |
| Alt 5 | **Deterministic investigator** (minimal-agentic form of Alt 2). Motif-based subgraph recovery, typed verified claims, LLM only narrates | L–M | M | M | H | H | M | M | ≈ $10 | H | Less fashionable; fewer keywords |

**Chosen primary direction: Alt 1, with Alt 5 as the entry to Alt 2.** A and B-core form the minimum coherent V2. Cluster C starts as Alt 5 and adds the agent arm of Alt 2 only as a comparison whose result is reported either way.

Why not the others as primary:
- **Alt 2 alone** optimises for the most fashionable words on the weakest ground: the data has no text and patterns come from templates, so a strong deterministic baseline probably wins, and the portfolio already has two agent credits.
- **Alt 3** would be the third financial-ML credit and would chase a benchmark whose published protocol differs from V1's and whose test labels have all been read. Two cheap pieces survive as supporting experiments: the blind LI evaluation and the pooled-vs-private ablation.
- **Alt 4** is excellent SDE material and the most at risk of solving a problem nobody stated. Its confirmation half is cheap and already mostly done (audit §5.5); its build half waits for a latency requirement from discovery interviews.

**Credible fallback:** Alt 0 + B-core.

**Evidence that would reverse the decision** is listed in §0.

**Explicit non-goals:** real bank data; production deployment; real-time payment interdiction; beating published baselines; a general chat interface over transactions; multi-agent systems; new datastores; fine-tuning; further Glue, SageMaker or EKS scale runs; Airflow; autonomous retraining or autonomous case disposition.

**Deferred:** graph features in the stream; GNN comparison; speculative emission; LI-Large evaluation (needs paid Glue); triage time study with analysts (only if practitioners are recruited); cross-platform training reproducibility (D92).

---

## 5. Architecture

V1 as built is drawn in `V1_EVIDENCE_AUDIT.md` §3. Proposed V2, with what changes:

```mermaid
flowchart LR
  classDef kept fill:#eef,stroke:#557
  classDef changed fill:#ffe9b3,stroke:#a60
  classDef new fill:#d6f5d6,stroke:#282

  subgraph onboard["Onboarding plane (cluster A)"]
    SAMPLE["Bank sample + brief"]:::kept
    PROP["Mapping proposer v2<br/>candidates · evidence · confidence · abstain"]:::changed
    CC["contract-check<br/>structural + reconciliation + referential<br/>+ distributional + shadow canary"]:::new
    APPR["Mapping approval<br/>maker ≠ checker · pinned hash"]:::new
    MUT["Mutation harness<br/>(test-time only)"]:::new
  end
  subgraph stream["Streaming plane (cluster B)"]
    RP["Replayer<br/>+ disorder injector · real-time pacing"]:::changed
    CON["Connectors<br/>refuse unapproved mapping hash · short linger"]:::changed
    CAN[("tx.canonical")]:::kept
    FL["Flink feature job<br/>operators unchanged<br/>per-source bound from measured lateness"]:::changed
    LM["Lateness + watermark monitor"]:::new
    SC["Scorer"]:::kept
    AL["Alert service"]:::kept
    ACC["Record accounting<br/>in = scored + late + dedup + held"]:::new
  end
  subgraph review["Review plane"]
    IDP["Identity provider (OIDC)"]:::new
    API["Review API<br/>JWT verified · identity → RLS context"]:::changed
    PG[("Postgres · RLS")]:::kept
    UI["Review UI"]:::changed
  end
  subgraph invest["Investigation plane (cluster C)"]
    TOOLS["Evidence tools<br/>read-only · tenant-scoped · as-of T · budgeted"]:::new
    DET["Deterministic investigator<br/>temporal-motif expansion"]:::new
    AGT["Tool-using agent (comparison arm)"]:::new
    VER["Claim verifier<br/>typed claims checked against the graph"]:::changed
    NAR["Narration from verified claims"]:::changed
    LOG[("Investigation event log<br/>checkpoint · resume · audit")]:::new
  end
  LAKE[("Iceberg lake")]:::kept
  GATE["Promotion gate<br/>paired block-bootstrap non-inferiority"]:::changed

  SAMPLE --> PROP --> CC --> APPR --> CON
  MUT -.-> CC
  RP --> CON --> CAN --> FL --> SC --> AL --> PG
  FL -.-> LM
  CAN & SC & AL -.-> ACC
  IDP --> API --> PG
  API --> UI
  PG --> TOOLS
  LAKE --> TOOLS --> DET & AGT --> VER --> NAR --> PG
  DET & AGT --> LOG
  LAKE --> GATE
```

Legend: blue = retained unchanged · amber = changed · green = new.

**Retained unchanged:** feature spec and reference implementation; Flink operators; Spark jobs; scorer; alert service; Postgres schema and policies; training code; models v3, L, S, T; all V1 results. V1 is tagged `v1.0` at `18d78f3` and stays reproducible.

### 5.1 Interfaces and contracts (proposals)

| Interface | Contract |
|---|---|
| `contract_check(mapping, sample, registry_snapshot) → Report` | JSON, schema-versioned. Each check: `id`, `family`, `fields`, `status ∈ {pass, warn, fail, inconclusive}`, `statistic`, `threshold`, up to 5 `evidence_rows`, `power_note`. Report: `verdict`, `unverifiable_fields`, hashes of mapping, sample and registry snapshot. Deterministic for fixed inputs |
| `propose_mapping v2 → Proposal` | Per field: `candidates[{ops, evidence, verifying_check_ids}]`, `chosen`, `confidence ∈ [0,1]`, `needs_human`, optional `question` |
| `bank_mappings(bank_id, mapping_version, sha256, state, proposed_by, approved_by, report_id)` | New table. States: `draft → structural_pass → semantic_pass → shadow → approved → live → retired`. A connector starts only if its loaded hash equals a `live` row |
| Stage timestamps | Kafka headers `ts.replay`, `ts.connector`, `ts.features`, `ts.scored`; alert row keeps `ts.alert`. Per-record Parquet for every latency run |
| `accounting.json` per run and partition | `canonical_in`, `scored`, `late`, `dedup_dropped`, `held_at_end`, `dlq`, `residual` (must be 0) |
| Evidence tools | Typed JSON schemas, bounded outputs (`limit ≤ 50`), deterministic ordering, every call takes the caller's verified tenant and the as-of time from the server-side run record, never from model output |
| `investigation_events(run_id, step, tool, args_hash, result_hash, edges_read, tokens, cost_usd, ts)` | Append-only. Resume = replay the log; tools are pure for fixed `(args, as-of, policy)` |
| Claims | `{type, args, tx_ids}` with `type ∈ {TRANSFER, FAN_IN, FAN_OUT, CHAIN, CYCLE, SCATTER_GATHER, GATHER_SCATTER, PASS_THROUGH, BIPARTITE}`; verifier returns `true/false + reason` |
| API identity | `Authorization: Bearer <JWT>`; tenant, role and subject come only from verified claims; headers `X-Bank`/`X-Role` are ignored outside an explicit development flag |

### 5.2 Trust boundaries

| Boundary | Untrusted side | Control |
|---|---|---|
| TB1 bank file → connector | Bank data and format | Structural validation, dead-letter topic, contract checks, approval before live |
| TB2 browser → API | Caller | OIDC token verification (issuer, audience, expiry, signature) |
| TB3 API → Postgres | Request-derived identity | `aml_api` role, RLS, context from verified claims only |
| TB4 investigation → lake | Model-chosen tool arguments | Tenant and as-of time bound server-side; visibility filter in the query layer; read-only role without `BYPASSRLS` |
| TB5 system → LLM provider | — | Aliased identifiers only; no secrets in prompts; spend cap enforced before the call, not after |
| TB6 model output → analyst | Model text | Only verified claims are shown as facts; narration cannot introduce identifiers or numbers; disposition stays human |

### 5.3 Deployment, rollback, failure recovery, observability

- **Flags:** `AML_API_AUTH=required|dev-headers`, `AML_CONNECTOR_REQUIRE_APPROVED_MAPPING`, `AML_WATERMARK_BOUND_MS` per source, `AML_INVESTIGATION=off|deterministic|agent`. Defaults reproduce V1 except authentication.
- **Rollback:** each change is a flag or a versioned mapping; database changes are additive tables with tested down-scripts; the watermark bound reverts to 120 s by config.
- **Failure recovery:** unchanged for the stream (checkpoints, transactional sink, idempotent alerts). Investigation runs resume from the event log. A connector whose mapping loses `live` status stops and reports rather than falling back.
- **Observability:** per-stage latency histograms; watermark lag and per-partition lateness histograms; accounting residual gauge (alert on non-zero); contract-check outcomes; investigation traces (one span per tool call, with edges read and cost).

---

## 6. Cluster A — Semantic data contracts and blind onboarding

**6.1 Problem.** A new bank supplies a sample `S` in an unknown format. The platform needs a mapping `M` in the connector language such that `canonical(M, r)` equals the true canonical record for every `r`, *without access to the truth at onboarding time*. V1 accepts any mapping that parses; the Bank C proposal parsed 100% and was wrong on four fields in every record.

**Formal assumptions.** (i) A registry of existing tenants' canonical data and a frozen FX table are available. (ii) The new bank exchanges some transfers with registered banks; the rate is measured, not assumed. (iii) FX rates are constant per currency in this generator (D36); for real data the equality becomes a tolerance band. (iv) The sample covers at least one full day.

**6.2 Root-cause hypotheses** (audit §5.4): identity is a cross-system property invisible to per-field checks; the checker measures coverage, not correctness; the assistant cannot express uncertainty; no approval gate exists.

**6.3 Fault taxonomy.**

| Class | Example | V1 detects? |
|---|---|---|
| T1 syntactic | Unparseable row | Yes (dead-letter) |
| T2 type/range | Unknown currency, negative amount | Yes |
| T3 silent, per field | Amount ×100; decimal locale; time-zone offset; day/month swap; wrong value-map entry | No [hypothesis; to be measured] |
| T4 silent, relational | Sender/receiver swap; account normalisation (prefix, padding, case); bank-code namespace | No (one observed case) |
| T5 cross-field | Paid/received amounts or currencies swapped | No [hypothesis] |
| T6 sampling | Value absent from the sample | No |

**6.4 Check families (the design).**

| Family | Invariant | Catches |
|---|---|---|
| K1 structural | Existing `onboard-check` | T1, T2 |
| K2 reconciliation | Same-currency rows: `paid == received` in minor units. Cross-currency rows: `received / paid` equals the frozen rate within tolerance | Scale, locale, swapped amounts, swapped currencies (not both at once; see failure modes) |
| K3 intra-file | `tx_id` unique; timestamps plausible and near-monotone in file order; date fields with every day ≤ 12 are flagged *ambiguous* until evidence resolves them | Day/month swap, offset errors, id column mistakes |
| K4 referential | (a) Account-format fingerprint (character classes, lengths) against registered banks. (b) Share of this bank's counterparty accounts at bank X that X already knows, compared with a band calibrated on existing bank pairs. (c) The bank's own code set must sit on the owning side | Account normalisation, sender/receiver swap, bank-code errors |
| K5 distributional | Log-amount by currency, self-transfer share, cross-currency share, payment-format mix against pooled tenants; thresholds from bootstrap between existing tenants | Scale errors in single-currency files, value-map errors |
| K6 shadow canary | Replay one day into scratch topics; compare feature null rates, degree statistics and score distribution with reference | Anything that breaks features silently |
| K7 metamorphic | Column permutation with a permuted mapping gives identical output; scaling and shifting inputs shifts outputs accordingly | Engine bugs, not mapping truth |

**Proposer v2: propose–verify–select.** For fields where a verifying signal exists, enumerate a small candidate set deterministically (for account identity: none, strip prefix at a delimiter, strip suffix, strip leading zeros, case-fold) and choose the candidate that maximises the referential statistic. The LLM proposes names, value maps and candidates and must attach the evidence and the check that would verify each; where no check can verify a field, it must return `needs_human` with a question. This replaces "the LLM writes the YAML and iterates until it parses".

**Competing approaches considered.** Human-only mapping with better checks (kept as the baseline arm); LLM whole-file proposal (V1; kept as a baseline); learned schema matchers (published work shows LLMs can bootstrap matching but need verification; out of scope to train one).

**6.5 State and control.** The state machine in §5.1. Approval is the first real use of V1's maker-checker table: proposer and approver must differ, and the approved hash is pinned.

**6.6 Invariants.** (I1) No mapping is live without an approval by a different principal and a matching hash. (I2) A connector refuses a mapping whose hash is not live. (I3) A report is reproducible from its three input hashes. (I4) `inconclusive` never silently becomes `pass`; it requires a recorded waiver.

**6.7 Failure modes.** A bank with no overlap with registered banks (legitimate; K4b returns `inconclusive`). Two errors that cancel in K2 (amounts and currencies both swapped): caught only by K5 per currency, so the families must be evaluated jointly. A customer base that really is different tripping K5: warnings need a human waiver, not an automatic fail. Small samples: each check reports its power.

**6.8 Complexity.** All checks are linear in the sample; K4 needs a set-membership lookup over at most a few million known accounts (a DuckDB join or a Bloom filter). Seconds per run. No LLM cost in the checker; the proposer costs cents per bank.

**6.9 Test oracle.** Mutation testing. Start from mappings known correct (A, B, C, and each blind schema once its author's truth is confirmed), apply fault operators per field, keep mutants that change the canonical output on at least 1% of records, and ask whether `contract-check` flags them. The oracle is construction: a mutant is wrong by definition.

**6.10 Adversarial and boundary cases.** All-new accounts; single-currency bank; JPY (no decimals) and BTC (eight); `1.234` meaning 1234 or 1.234; daylight-saving gaps; duplicate ids across files; header rows and byte-order marks; reversals and negative amounts; 50-row and 100,000-row samples; a format the engine cannot express (XML, fixed-width).

**6.11 Blind schemas.** Two sources, neither designed alongside the engine:
1. **Public payment message standards rendered with synthetic content** (proposal; specifications to be checked at build time): an ISO 20022 credit-transfer message (XML), a NACHA-style fixed-width file, and a SWIFT MT103-style tagged message. These will require engine operations V1 lacks. That is the point: the count of code changes is reported, not hidden.
2. **Formats authored by independent people** from a one-page brief, without sight of the engine's operation list (recruitment in `FDE_VALIDATION_AND_RESUME.md`).

**6.12 Ablations.** Each family removed; sample size 100 / 1,000 / 10,000; with and without the registry; LLM whole-file vs propose–verify–select; model tier.

**6.13 Statistics.** Kill rate with Wilson intervals by fault class; false-alarm rate with a one-sided bound on correct mappings; multiple-testing control across checks so the family-wise false-alarm rate stays at or below 5%; time-to-onboard reported descriptively (median and range) because *n* is small; proposer calibration by Brier score and a reliability plot.

**6.14 Debugging workflow.** Report id → rerun one check with `--explain` → five counterexample rows shown raw and canonical side by side → bisect the mapping's operations.

**6.15 Limitations.** Content is synthetic; the referential check depends on overlap; the constant-FX assumption is generator-specific; independent authors are engineers, not banks.

**6.16 Showing you understand it.** Hand-write K2, K4 and the mutation operators. Derive the power of the overlap test for sample size *n* and null rate *p₀* on paper. Explain in two minutes why no per-field rule can detect an identity error.

---

## 7. Cluster B — Event-time latency, completeness and accounting

**7.1 Problem and model.** Ingest-to-alert latency decomposes as

`L = L_connector + L_watermark + L_commit + L_score + L_alert`.

- `L_watermark`: with out-of-orderness bound `B` (event time), timestamp granularity `g`, and event-time speed `v` (event seconds per wall second), a record is released when the stream reaches `ts + B` rounded up to the next representable timestamp, so `L_watermark ∈ [B/v, (B+g)/v]`. In V1, `B` = 120 s and `g` = 60 s. At replay `v` ≈ 386 this is 0.3–0.5 s at the median density and about 9 s in the dense opening; **at `v` = 1 it is 120–180 s**.
- `L_connector` ≈ uniform(0, poll timeout) when a batch does not fill (V1: 0–1 s).
- `L_commit` ≈ a fraction of the checkpoint interval under exactly-once with a `read_committed` consumer (V1: 0.8 s at 1 s; about 30 s on EKS).
- Completeness: a leg is late when its disorder exceeds `B`; late legs go to `tx.late` and produce no features.

The engineering question is the trade between `B` (latency) and the late rate (completeness), given a requirement. V1 chose `B` as "a small safety margin" in event time and measured latency in wall time under replay, which hid the trade.

**7.2 Hypotheses and status.** H1 watermark wait explains the tail — supported by percentile match; needs per-record confirmation. H2 connector micro-batch — certain from code. H3 commit visibility — likely. H4 the at-least-once loss is partition-aligned — strongly supported; cause open. H5 the 398 unscored EKS messages are rows held at end of stream — untested.

**7.3 State and control model (to be able to draw from memory).** Source: per-partition watermark generators, minimum across non-idle splits. Dedupe: keyed by `tx_id`, state cleared by an event-time timer at `ts` + 48 h. Account features: keyed by account, `pending[ts] → legs`, a 72-hour log, one event-time timer per pending timestamp. Join halves: keyed by `tx_id`, emits when both partials arrive, orphan timer in event time. Sink: transactional producer; pre-commit at checkpoint, commit on checkpoint-complete notification. Exactly-once boundary: source offsets, operator state and sink transaction move together.

**7.4 Competing designs for lowering `L_watermark`.**

| Option | Idea | Verdict |
|---|---|---|
| 1 | Set `B` per source from measured lateness (a high quantile), keep the event-time sort | **Adopt.** Simplest; preserves batch parity for on-time data. Requires a lateness monitor and a stated late-rate budget |
| 2 | Allowed lateness with recomputation of later features for that account | Reject. A late leg invalidates every later feature in its windows; the cascade is complex and breaks the simple operator chain |
| 3 | Speculative emission on arrival, final emission at the watermark, with provisional → confirmed alerts | Stretch. Doubles scoring; needs retraction semantics downstream; measure how often speculative and final decisions differ before building |
| 4 | Processing-time features | Reject. Loses determinism and parity |
| 5 | State the service level the design supports and tie it to a requirement | **Adopt.** Transaction monitoring may not need seconds; ask practitioners |

**7.5 Invariants.** Conservation: `canonical_in = scored + late + dedup_dropped + held_at_end` per run and per partition, residual 0. Order: partials for one account leave in `(ts, tx_id, direction)` order. Determinism: for disorder ≤ `B`, the output set does not depend on arrival interleaving. Exactly-once: output multiset equals the no-fault baseline under any single process kill. Idempotence: one alert per `tx_id`.

**7.6 Failure modes to test.** A silent bank stalling the minimum watermark; idleness letting the watermark pass unarrived legs; the dense opening; sparse final days; hot accounts (one account has 6.27 M legs on HI-Large); checkpoint duration above the interval; **an outage longer than the sink's transaction timeout (600 s)**, where pending transactions abort and exactly-once can silently lose data on restore — no V1 result file covers this (the restart tests bring the TaskManager back within seconds); kill during a checkpoint; duplicate delivery from connectors.

**7.7 Resource trade-offs.** Pending-buffer size grows with rate × `L_watermark`; smaller `B` shrinks state. Shorter checkpoints lower `L_commit` and raise checkpoint overhead and, on cloud storage, cost (V1 chose 30 s on EKS for that reason).

**7.8 Implementation contracts.** Stage-timestamp headers; a per-record latency table for every run; a lateness histogram per partition; `accounting.json`; replayer options for real-time pacing, sub-minute deterministic jitter *for latency runs only* (parity runs stay on raw timestamps), and a disorder injector with a seeded delay distribution.

**7.9 Test oracle.** For outputs: the Spark reference (existing parity gate). For latency: the analytic model, predicted against measured per record. For accounting: the conservation equation.

**7.10 Ablations.** `B` ∈ {0, 5 s, 30 s, 120 s}; pacing by rate and by speed-up ∈ {1, 10, 60, 600}; checkpoint ∈ {0.5, 1, 5 s}; connector linger ∈ {50 ms, 1 s}; injected disorder with mean ∈ {0, 1, 5, 30 s} and a heavy-tailed variant.

**7.11 Statistics.** Per-record latency (≥ 10⁵ records per cell) with bootstrap intervals on p99; coefficient of determination between predicted and measured watermark wait; late rate with exact binomial intervals; pass counts over 20 runs with Wilson intervals.

**7.12 Debugging workflow.** Stage timestamps locate the stage. For the watermark stage: plot watermark, maximum event time and wall time together; read `currentInputWatermark` and `currentOutputWatermark` per operator; check `pendingRecords` and backpressure. For accounting: per-partition offsets from the admin API against per-partition consumed counts.

**7.13 Limitations.** One laptop; synthetic disorder; minute-resolution timestamps; no real latency requirement until interviews supply one.

**7.14 Showing you understand it.** Derive `L_watermark` at a whiteboard. Before each ablation run, write down the predicted p50 and p99 and compare afterwards. Write a toy event-time sorter with watermarks, unaided. Explain two-phase commit in the sink and the transaction-timeout hazard.

---

## 8. Cluster C — Budgeted evidence investigation with verifiable claims

**8.1 Problem.** Given an alert on transaction `tx*` at time `t*` for tenant `b`, a visibility policy `π_b`, an as-of time `T` (alert time, or review time `t* + Δ`), and a budget (tool calls, edges read, tokens, seconds): return (i) an evidence set `P̂`, (ii) typed claims each verified against the visible graph, (iii) a typology hypothesis with its supporting and contradicting claims, (iv) a narrative built only from verified claims, (v) what could not be determined. Ground truth for (i) is the pattern instance `P*` containing `tx*` from the IBM pattern files; for a false-positive alert `P* = ∅`.

**Assumptions.** Pattern instances are connected through accounts; unpatterned laundering rows are outside the recovery metric and reported separately; evidence at review time is legitimate (an analyst works a case after the alert) and is evaluated as a separate condition, never mixed with alert-time results.

**8.2 Root causes addressed** (audit §5.2): time cut-off, retrieval reach, ego-centric identifiability, fragile sample, absence of a deterministic baseline, a metric unrelated to the analyst's decision.

**8.3 Arms.**

| Arm | Description | Purpose |
|---|---|---|
| 0 | V1 evidence builder (2 hops, 72 h, 150 edges by amount) | Baseline |
| 1 | **Deterministic investigator.** Best-first expansion from the alerted edge. Priorities: time-respecting adjacency, short-window fan-in/out degree, pass-through (amount in ≈ amount out, short hold), cycle closure within a hop limit, common intermediaries between a source and a sink. Per-hub sampling by time proximity and amount similarity. Typology by structural rules on the recovered subgraph | Strong non-LLM baseline; probable production design |
| 2 | Fixed workflow: arm 1's evidence → one LLM call for typology and narrative | Isolates the value of better evidence for the V1 design |
| 3 | Single tool-using agent choosing its own expansions with the tools below | Tests whether model-directed exploration beats heuristics at equal budget |
| 4 | Multi-agent | **Not built.** No sub-task here is independent enough to justify separate contexts; coordination cost with no parallel gain. Revisit only if arm 3 beats arm 1 and its failures are planning failures |

**Tools (arm 3; arm 1 uses the same functions directly).** `get_account_activity(account, window, direction, limit, order)`, `get_counterparties(account, window, direction, top_k_by)`, `find_paths(src, dst, max_hops, window)`, `find_cycles(account, max_hops, window)`, `get_tx(tx_ids)`, `account_summary(account, window)`, `submit_claims(claims)`. All read-only. Tenant and as-of time are bound by the harness from the authenticated run, not supplied by the model.

**8.4 State, checkpoints, stopping.** State = frontier, visited edges, budget counters, claims, hypotheses. Every tool call appends to the event log before its result is used; resume replays the log (tools are pure for fixed arguments, as-of time and policy, so replay is idempotent). Stop when: the budget is exhausted (enforced by the harness, never by the model); no candidate expansion scores above a threshold; a hypothesis has the claims its type requires; or malformed tool output persists after two schema-guided retries (the run ends as `needs_review`).

**8.5 Verified claims.** The model or the deterministic investigator submits typed claims; a pure function checks each against the visible edges: endpoints and direction for `TRANSFER`; at least *k* distinct sources into one centre within a window for `FAN_IN`; a time-respecting sequence for `CHAIN`; closure for `CYCLE`; one source, several intermediaries and one sink with ordered legs for `SCATTER_GATHER`. Only verified claims are shown as facts. Narration must cite claim ids and may not introduce identifiers or numbers (V1's number rule is reused for that). This upgrades V1's guarantee from "cited things exist" to "stated structure holds". It does not make prose emphasis or omission correct; a human audit sample measures that residue.

**8.6 Security design (only as deep as the design needs).**
- Assets: other tenants' transactions; analyst judgment; spend.
- Attacker: can place text in a field a bank supplies (if memos are ever kept) or craft transactions; cannot alter the harness.
- Properties **enforced by code**: every tool result lies inside `π_b` and at or before `T` (query-layer filter, property-tested with generated cross-tenant requests); no tool writes; budgets cannot be exceeded; disposition requires a human. These hold whatever the model outputs.
- Properties **only observed**: the model does not follow injected instructions; narration is not skewed. Report with repeated trials and intervals, separately from the enforced ones.
- V1's injection suite is rerun only if free text enters evidence; otherwise the claim is retired.

**8.7 Failure modes.** Hub explosion; loops and repeated calls (detected by argument hash); premature stopping; typology asserted on false positives; verifier-rejected claims resubmitted with trivial edits; provider errors and timeouts (bounded retry with backoff, then `needs_review`); nondeterminism across runs (measured by repeats).

**8.8 Complexity and cost.** Tool queries are indexed range scans by account and time. Best-first expansion is `O(E_read log E_read)`. Cycle search is bounded by hops (≤ 4) and window. Arms are compared at equal `E_read`; LLM arms also report tokens, dollars and seconds per case.

**8.9 Test oracle.** `P*` membership for recovery; hand-built graphs for every claim type, including negatives (wrong direction, path not time-respecting, too few sources); false-positive alerts must end with no typology.

**8.10 Adversarial and boundary cases.** Alert at the first transaction of a pattern; patterns longer than 72 h; hubs with 90,000 edges; benign look-alikes (payroll fan-out, merchant fan-in); timestamp ties; self-transfers; cross-bank patterns under private visibility.

**8.11 Ablations.** As-of time (alert, +24 h, +72 h); visibility (pooled, private); budget levels; tool subsets; model tier; verifier feedback on or off; each priority heuristic removed.

**8.12 Statistics.** Primary: transaction-level F1 of `P̂` against `P*` at a fixed budget, as-of alert, paired bootstrap over cases for differences between arms. At least 30 cases per type and 100 false positives, drawn from HI-Medium periods never used for prompt tuning or the M06 eval. Three repeats per case for LLM arms to separate case variance from run variance. McNemar for typology. All protocols frozen before the first run.

**8.13 Decision rule (pre-registered).** Ship arm 1 + constrained narration unless arm 3 improves recovery F1 by at least 0.05 absolute at equal edges-read with the 95% interval excluding 0, **and** does not raise the false-pattern rate. Otherwise the agent is documented as a negative result.

**8.14 Limitations.** Template-generated patterns favour deterministic search; there is no customer text, KYC or adverse media, so the task is narrower than a real investigation; the recovery metric rewards generator structure.

**8.15 Showing you understand it.** Hand-write the claim verifier and one motif search. Design the tool schemas and defend each bound. Explain why arm 4 is not built. Read ten trajectories and classify each failure as retrieval miss, early stop, wrong claim, or narration drift.

---

## 9. Supporting designs (baseline, not flagships)

| ID | Design | Acceptance idea |
|---|---|---|
| S1 | **Authentication and identity propagation.** OIDC provider in the compose stack; API verifies issuer, audience, expiry and signature; tenant, role and subject come only from claims and feed `tenant_tx`; audit rows record the token id | HTTP-level negative controls (missing, expired, wrong audience, forged tenant, role escalation), each failing on its own check; existing 32 RLS checks stay green |
| S2 | **Visibility model.** State whether the platform is a consortium (pooled features, own-plus-counterpart evidence) or private (features from tenant-visible legs only). Scope the evidence query accordingly | Property test: no evidence row outside the policy; offline ablation of detection under private features, reported whatever it shows |
| S3 | **Promotion gate.** Paired block bootstrap on the metric difference, blocks by account or day; margin fixed in advance; seeds on both sides; gate rows used for neither tuning nor training; threshold selection nested in each resample | No-change control passes in ≥ 18 of 20 trials; a model trained on 1% of rows is rejected in ≥ 18 of 20 |
| S4 | **Monitoring.** Replace the PSI rule with (i) cluster A's invariants run continuously on live windows (a scale or mapping break is the drift that matters most) and (ii) score and alert-rate monitors with thresholds calibrated on ≥ 30 unshifted bank-days | False-alarm bound stated; detection measured against induced faults whose effect on precision and recall is also measured |
| S5 | **Detection evidence.** Leakage-free matched-volume comparison (threshold from HI-Large validation); blind evaluation of frozen T on LI-Small and LI-Medium | Pre-registered; one read; reported whatever it shows |
| S6 | **CI.** Nightly compose-based integration job; contract-check golden tests; a small no-API evaluation regression; dependency and image scan; type checking on new modules | Green on `main`; a seeded regression fails the gate |

---

## 10. Are agents justified?

Partly, and only as an experiment. The default V2 design is a deterministic investigator plus constrained narration: predictable cost, checkable output, no new attack surface. A single tool-using agent is built as a comparison arm with a pre-registered adoption rule (§8.13). A multi-agent design is not justified by any failure observed in V1 and is not built. If the reconciliation session gives agent engineering to the other project, arm 3 is dropped and cluster C remains coherent.

---

## 11. Skeptical self-review

- **Is the problem worthwhile?** A: yes; silent mis-mapping is a real, expensive failure in integrations, and V1 reproduced it by accident. B: the confirmation half is clearly worthwhile; the build half needs a requirement. C: worthwhile as a question ("does an agent beat a graph algorithm here?"); weaker as a product, because the data lacks what real investigations use.
- **Could something simpler work?** For A, a human with better checks may match the proposer; that arm is in the experiment. For B, changing two configuration values and stating the service level the design actually supports may be all that is needed. For C, arm 1 probably suffices.
- **Is the evidence valid?** Mutation testing has a clean oracle. The latency model is falsifiable per record. Subgraph recovery has exact ground truth but is generator-specific. Blind schemas are only as blind as their authors are independent.
- **Are the clusters deep enough?** A and B each have a formal model, invariants, an oracle and ablations. C does too, but three flagships risk breadth again. If only two can be done properly, do A and B.
- **Does it complement the rest?** A and the external validation are new to the portfolio. B deepens the one area where AML is already strongest. C overlaps prior agent credits and differs in rigour.
- **Is real customer evidence feasible?** Practitioner interviews: plausible but uncertain. Independent integrators and schema authors: feasible. Real customers: no, and nothing should be worded as if so.
- **What can be removed?** Arm 3, S4, the LI evaluation and the speculative path can all go without breaking coherence.
- **What would change the recommendation?** See §0.

**Revision made after this review:** cluster B was cut to its confirmation and policy half in the minimum scope; cluster C's agent arm was made conditional with a pre-registered adoption rule; S4 was folded into cluster A's invariants rather than kept as a separate drift project.

---

## 12. Sources

Job postings: listed with URLs in §2 (fetched 2026-12-09 to 2026-12-11; several served as stored copies).

Technical:
- Egressy et al., "Provably Powerful Graph Neural Networks for Directed Multigraphs", AAAI 2024, arXiv:2306.11586v3. https://arxiv.org/html/2306.11586v3
- Blanuša et al., "Graph Feature Preprocessor: Real-time Subgraph-based Feature Extraction for Financial Crime Detection", arXiv:2402.08593v2, 2024. https://arxiv.org/abs/2402.08593v2
- Beurer-Kellner et al., "Design Patterns for Securing LLM Agents against Prompt Injections", arXiv:2506.08837v3, 2025-06-27. https://arxiv.org/abs/2506.08837v3
- Parciak et al., "Schema Matching with Large Language Models: an Experimental Study", VLDB 2024 TaDA workshop, arXiv:2407.11852. https://arxiv.org/abs/2407.11852v1
- Liu et al., "Magneto: Combining Small and Large Language Models for Schema Matching", PVLDB 18(8), 2025, arXiv:2412.08194. https://arxiv.org/html/2412.08194v2
- Apache Flink documentation, "Generating Watermarks". https://ci.apache.org/projects/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/
- The Wolfsberg Group, "Statement on Effective Monitoring for Suspicious Activity" (2024-07-01) and Part II (2025-08-27). https://wolfsberg-group.org/news/69 · https://wolfsberg-group.org/news/the-wolfsberg-group-publishes-its-second-statement-on-effective-monitoring-for-suspicious-activity
- OWASP Top 10 for LLM Applications, 2025 edition (LLM01 prompt injection, LLM06 excessive agency), as summarised by secondary sources; a 2026 edition is reported by the Cloud Security Alliance (2026-10-21). The OWASP pages themselves were not opened in this session. https://cloudsecurityalliance.org/articles/the-owasp-top-10-for-llm-applications-2026-what-changed-and-why-it-matters

Not verified in this session and to be checked before use: the exact message specifications for ISO 20022, NACHA and SWIFT MT formats named in §6.11.
