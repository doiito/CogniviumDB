# CogniviumDB Semantic & Governance Layer Technical Guide

> [**简体中文**](SEMANTIC_GOVERNANCE_OVERVIEW.md) · **English**
>
> Read alongside the [Architecture Overview](ARCHITECTURE_OVERVIEW.en.md), the
> [Engine Technical Guide](ENGINE_OVERVIEW.en.md), and the
> [Retrieval & Graph Layer Technical Guide](RETRIEVAL_LAYER_OVERVIEW.en.md). This document
> focuses on the knowledge model and Claim lifecycle (`src/model.rs`,
> `src/engine/knowledge.rs`, `src/engine/claim_lifecycle.rs`), Agent Memory
> (`crates/resource-api`, `src/engine/memory*.rs`), the semantic layer (`crates/semantic`,
> `src/engine/semantic*.rs`, and the schema catalog), identity and policy
> (`src/api/authorization.rs`, `crates/policy`, `crates/policy-floor`, `crates/auth-token`,
> `crates/transport-tls`), hooks and trust (`crates/hook-ir`, `src/engine/hook_rules.rs`,
> `hook_trust.rs`), deletion and retention (`crates/deletion-api`,
> `src/engine/deletion_ledger/`, `crates/retention-*`), and audit/outbox
> (`src/engine/query_audit.rs`, `crates/audit-archive*`). The project is in
> **Production Preview**; implemented capabilities and open gates are separated in Section 10.

---

## 1. Positioning and Boundaries of the Semantic & Governance Layer

### 1.1 Where It Sits in the Architecture

In CogniviumDB, the semantic and governance layer sits between the access layer (HTTP/JSON, gRPC,
SDKs, C ABI, MCP) and the storage kernel, alongside the retrieval and graph layer. It does not ask
“how do we recall candidates faster”; it answers a more fundamental set of questions:

- Which source material, byte range, or timecode supports a piece of knowledge?
- When was it valid in business time, when was it recorded in system time, and when was it
  replaced or expired?
- How do the four Agent Memory kinds distinguish provenance, freshness, feedback, and
  consolidation?
- How does an external JSON-LD document become deterministic, verifiable, versioned canonical
  truth?
- Who may read or modify which object and field, in which tenant, workspace, and purpose?
- Can deletion, legal hold, retention, hook routing, and audit leave recoverable evidence in the
  same commit?

The layer brings knowledge, memory, semantic schemas, identity policy, and governance actions
under one commit and recovery model: domain objects carry tenant, version, time, and proof;
changes pass authorization, policy, and hook decisions; commits write audit and outbox records;
and recovery revalidates durable proofs instead of trusting in-process state.

### 1.2 Main Responsibilities

- **Evidence-first knowledge model**: accept observations with provenance as `Observation`, keep
  locatable evidence in `Evidence`, express verifiable conclusions as `Claim`, and support
  bitemporal visibility, contradiction relations, and explicit lifecycle transitions.
- **Agent Memory**: maintain Working, Episodic, Procedural, and Reflective memory with source
  digests or provenance references, TTL, feedback, feedback adjudication, and explicit
  consolidation.
- **Bounded semantic layer**: compile Context, Shape, Ontology, and Projection under a local,
  network-free, script-free safe profile, isolated per tenant with generations and proofs.
- **Identity and authorization**: map authenticated principals to tenants and capabilities, with
  a replaceable `AuthorizationProvider`, bounded policy kernel, short-lived capability checks,
  mTLS/SPIFFE session identity, an independent policy floor, and object security anchors.
- **Governance and audit**: control write/query/event stages through signed Hook IR and trust
  chains; manage cleanup through the deletion ledger, legal hold, retention, and proof providers;
  and preserve traceability through same-transaction audit, outbox, Query audit pages, and
  archiving.

### 1.3 Explicit Boundaries

- **Not a full standards implementation**: the semantic layer implements bounded safe profiles,
  not full JSON-LD 1.1, Shape Core, SPARQL, or general RDF dataset canonicalization. Remote
  contexts, scripts, blank nodes, and similar constructs remain rejected or open; ontology-derived
  data is not silently mixed into canonical truth.
- **Not a complete policy certification**: the policy kernel, policy floor, object security anchor,
  and enforcement on selected entry points exist, but full all-entry ABAC, the trusted label write
  path and label revocation, and independent schema-admin/RBAC remain open gates. Local passing
  records do not equal full-product security certification.
- **Not an external compliance system**: external deletion tickets, regulatory signatures, WORM
  storage, KMS/HSM, and real cloud bucket acceptance are outside what the local database can
  prove. S3 Object Lock delivery is a deployment contract, and local staging is explicitly not
  WORM.
- **Not unbounded trust**: the policy floor depends on a trusted host/operator refreshing it
  independently and cannot defend against an operator/root rolling back both the database and the
  external policy source. Hook rules and trust transitions are bounded by signatures and durable
  generations, not a replacement for an external identity system.
- **Not a replacement for retrieval or storage**: this layer defines authoritative objects,
  schemas, and governance constraints; index construction, query planning, snapshot reads, and
  storage reclamation belong to the retrieval/graph layer and storage kernel, and final reads
  still revalidate against authoritative state.

### 1.4 Design Orientation

- **Evidence and proof first**: conclusions, derivations, projections, authorization, and
  deletion bind to readable proofs or receipts rather than only an in-memory boolean.
- **Tenant isolation and default deny**: tenants come from authenticated principals; cross-tenant
  objects are treated as invisible; policy, semantic catalogs, memory, and deletion ledgers are
  tenant-scoped.
- **Immutability and generations**: Context, Shape, Ontology, Projection, policy, and trust chains
  use content addressing, append-only records, or CAS-guarded generations; activation and rollback
  are explicit transactions.
- **Fail closed**: malformed input, unknown fields, exhausted budgets, digest mismatch, expired
  policy floor, expired or incorrectly signed Hook rules return stable errors—no guessing, silent
  degradation, or partial publication.
- **Bounded execution**: parse depth, node counts, schema size, rule counts, closure and projection
  rows, deadlines, memory, and I/O budgets have explicit limits checked before commit or output.

---

## 2. Code Structure and Module Map

The semantic and governance layer spans foundation crates and the Engine composition root.
`crates/semantic`, `crates/policy`, `crates/hook-ir`, `crates/auth-token`, and
`crates/transport-tls` remain relatively independent and do not depend back on concrete storage
or HTTP implementations. The Engine (`src/engine/`) owns transaction state, tenant catalogs, active
generations, durable proofs, and commit coordination. The API (`src/api/`) handles credential
extraction, action mapping, and error envelopes.

```mermaid
flowchart TB
  subgraph ACCESS["Access, Identity, and Transport"]
    AUTHAPI["src/api/authorization.rs: Action / AuthorizationProvider / dual-subject approval"]
    TOKEN["crates/auth-token: VerifiedCapability / TrustSnapshot"]
    TLS["crates/transport-tls: TLS 1.3 / SPIFFE / ReloadableTls"]
    CRED["crates/credentials"]
  end

  subgraph DOMAIN["Knowledge and Agent Memory"]
    MODEL["src/model.rs: Observation / Evidence / Claim / Contradiction / AuditEvent / OutboxEvent"]
    KNOW["src/engine/knowledge.rs / knowledge/ / claim_lifecycle.rs / claim_batch_transition.rs"]
    OBSQ["src/engine/observation_quarantine/"]
    CONTRA["src/engine/contradiction/"]
    MEMAPI["crates/resource-api: Memory* DTO / MemoryWriteRequest"]
    MEMENG["src/engine/memory.rs / memory_ttl.rs / memory_feedback*.rs / memory_consolidation*.rs"]
  end

  subgraph SEMANTIC["Semantic Layer"]
    SEMK["crates/semantic: Context / Shape / Ontology / Projection / export"]
    SEMENG["src/engine/semantic*.rs / shape_set_* / ontology_* / projection_set_* / semantic_projection_build.rs"]
  end

  subgraph GOVERN["Governance, Policy, and Retention"]
    POLICY["crates/policy: PolicySnapshot / ObjectGrant / EvaluationBudget"]
    FLOOR["crates/policy-floor: PolicyFloorProvider / PrivateFilePolicyFloors"]
    SEC["src/engine/object_policy/ + object_labels/"]
    HOOK["crates/hook-ir + src/engine/hook_rules.rs / hook_trust.rs"]
    DEL["crates/deletion-api + src/engine/deletion_ledger/ + deletion_ledger.rs"]
    RET["crates/retention-* + src/engine/retention_* / artifact_retention*"]
    AUDIT["src/engine/query_audit.rs / delivery_log/ / outbox_page.rs + crates/audit-archive*"]
  end

  AUTHAPI --> TOKEN
  AUTHAPI --> TLS
  AUTHAPI --> POLICY
  AUTHAPI --> SEC
  TOKEN --> CRED
  POLICY --> SEC
  FLOOR --> SEC
  HOOK --> KNOW
  HOOK --> MEMENG
  HOOK --> SEMENG
  HOOK --> DEL
  MODEL --> KNOW
  OBSQ --> MODEL
  CONTRA --> MODEL
  MEMAPI --> MEMENG
  MEMENG --> MODEL
  SEMK --> SEMENG
  SEMENG --> MODEL
  DEL --> MODEL
  RET --> DEL
  AUDIT --> MODEL
```

Main modules and responsibilities:

| Module | Primary responsibilities |
|---|---|
| `src/model.rs` | Defines `Observation`, `Evidence`, `Claim`, `ContradictionRelation`, `AuditEvent`, `OutboxEvent`, `TransactionRecord`, `ManagementRecord`, and memory/deletion/semantic DTOs |
| `src/engine/knowledge.rs`, `knowledge/` | Observation ingestion, validation and promotion, Claim queries and transition entry points, evidence and authority coordination |
| `src/engine/claim_lifecycle.rs`, `claim_batch_transition.rs` | Claim transition matrix, replacement checks, batch transitions guarded by `expected_system_from`, durable application |
| `src/engine/observation_quarantine/` | Quarantined observation TTL configuration, state-shape validation, expiry transitions, paged selection, bounded reaping |
| `src/engine/contradiction/` | Opening/resolving contradiction relations, evidence polarity, Claim transition plans, durable envelope checks, paged query |
| `crates/resource-api`, `src/engine/memory*.rs` | Agent Memory DTOs and validation, versions/deletion/TTL, feedback and adjudication, explicit consolidation and proof |
| `crates/semantic` | Safe JSON-LD processing, canonical JSON, Shape compilation/validation, Ontology closure, Projection rules, and export kernel |
| `src/engine/semantic*.rs`, `shape_set_*`, `ontology_*`, `projection_set_*` | Tenant catalog registration, generation state machines, CAS activation, semantic document transactions, shadow builds, historical reads |
| `crates/policy` | Immutable tenant-local policy snapshots, rule matching, field/whole-object/relationship authorization, evaluation budget, stable digest |
| `crates/policy-floor` | Independent policy-floor source outside database backup lifecycle, private-file/directory providers, generation and freshness checks |
| `src/engine/object_policy/` | Object policy publication/activation, anchor bootstrap/activate, security-state head, policy leases, succession, history maintenance |
| `src/api/authorization.rs` | 30 `Action`s, `AuthorizationProvider`, `AuthorizedPrincipal`, request-context headers, dual-subject approval, denial mapping |
| `crates/auth-token` | JWT/JWS capability verification, issuer/audience/time/constraint checks, and `TrustSnapshot` |
| `crates/transport-tls` | Bounded TLS 1.3 material, SPIFFE workload identity, session generation, hot-reload snapshots, revocation, admission policy |
| `crates/hook-ir`, `src/engine/hook_rules.rs`, `hook_trust.rs` | Signed, bounded, deterministic Hook IR; five-stage rule checks, trust snapshots/transitions, audit/outbox routing |
| `crates/deletion-api`, `src/engine/deletion_ledger/`, `deletion_ledger.rs` | Deletion intent, target digests, revisions, legal hold, domain proofs, scheduling, retry, bounded cleanup |
| `crates/retention-*`, `src/engine/retention_*`, `artifact_retention*` | Artifact retention deadline/class, retention catalog and generations, projection, reclamation, control-plane API |
| `src/engine/query_audit.rs`, `delivery_log/`, `outbox_page.rs`, `crates/audit-archive*` | Query audit page replay/history paging, outbox paging/delivery records, local archive staging, S3 Object Lock delivery |

---

## 3. Knowledge Model: Claim, Evidence, Observation, Bitemporal Time, and Contradictions

### 3.1 Observations, Evidence, and Conclusions

The knowledge entry point records a provenance-bearing observation as `Observation`.
`ObservationInput` contains:

- `subject`, `predicate`, and `object` (`TypedValue`);
- business validity times `valid_from` / `valid_to`;
- `confidence`, optional `text`, `embedding`, `context_hash`, and `attributes`;
- an `EvidenceInput`: `artifact_uri`, `content_hash`, `locator`, optional `artifact_id`, and
  `trust`.

A persisted `Observation` binds tenant, idempotency key, status, gate violations, creation time,
`commit_seq`, optional `artifact_ref` (with exact artifact version and `system_from`), and
quarantine information. `Evidence` keeps a locatable source and version; `Claim` binds one or more
pieces of evidence through `evidence_ids` and keeps `observation_id`, confidence, text/embedding,
and hydration attributes.

`ObservationStatus` distinguishes `Committed`, `ReviewRequired`, `Rejected`, and `Expired`.
Quarantine is controlled by `ObservationQuarantineConfig`: by default `ReviewRequired` is kept for
30 days and `Rejected` for 7 days; TTL may be 1 second to 10 years or explicitly disabled. A
quarantine record carries `retention_class`, `expires_at`, and `policy_version`. A mismatched
status/quarantine shape, invalid deadline, or unsupported policy version is treated as corruption
on read or recovery. Expiry advances through idempotent batches in `observation_quarantine`; batch
selection, read work, deadlines, and memory are budgeted, so full-database scans do not block the
main path.

### 3.2 Bitemporal Claim Visibility

`Claim` carries two timelines:

- **business validity**: `valid_from` / `valid_to`;
- **system recording**: `system_from` / `system_to` (aligned with monotonically increasing commit
  sequence).

`Claim::visible_at(snapshot, valid_time)` returns visible only when the system interval contains
`snapshot`, the business interval contains `valid_time`, and status is `Verified` or `Contested`.
Historical queries can therefore pin a commit snapshot and a business instant: what was known at
that time, and when the fact was actually valid. Replacement or version closure writes
`system_to` to close the old version instead of overwriting history in place.

### 3.3 Contradiction Relations and Evidence Polarity

`ContradictionRelation` represents a conflict between two Claims. It carries left/right Claim IDs,
status (`Open` / `Resolved`), `ContradictionEvidenceLink` entries (each binding `claim_id`,
`evidence_id`, and `Support` / `Refute` polarity), a reason code/reason, creation and opening
commit sequences, and a system-time interval. Resolution records a `ContradictionResolution`:

- resolution kind: `DominantClaim`, `ContextDependent`, or `FalsePositive`;
- resolver: `Reviewer` or `Policy`, with id and optional version;
- reason code, reason, dominant Claim when applicable, and resolution commit sequence.

Opening and resolving contradictions is not a single-table update. `contradiction/transaction.rs`
validates relation shape, tenant and versions of both endpoint Claims, evidence links, the
previous relation version, and an explicit Claim transition plan. It writes the relation, Claim
transitions, `AuditEvent`, and `OutboxEvent` in one durable management record. The durable envelope
rechecks record ID, tenant, commit sequence, audit object list, event type, and format version,
and recovery replays with the same rules. The query side reads relations through fixed-snapshot
pages bounded by max rows, materialized bytes, and deadline, returning a storage read receipt.

---

## 4. Claim Lifecycle and Replacement Constraints

### 4.1 States and Allowed Transitions

`ClaimStatus` has six states: `Proposed`, `Verified`, `Contested`, `Rejected`, `Superseded`, and
`Expired`. `claim_lifecycle.rs` explicitly implements these ten allowed edges:

| From | Allowed destinations |
|---|---|
| `Proposed` | `Verified`, `Rejected` |
| `Verified` | `Contested`, `Rejected`, `Superseded`, `Expired` |
| `Contested` | `Verified`, `Rejected`, `Superseded`, `Expired` |

All other transitions are rejected; a Claim in `Rejected`, `Superseded`, or `Expired` cannot be
“revived” by a status transition. Transition callers supply `expected_system_from`, compared with
the current system version as optimistic concurrency control. Batch transitions and contradiction
transactions reuse the same validation and durable application path, so concurrent callers cannot
overwrite a result derived from a stale version.

### 4.2 Replacement Constraints

`Superseded` is the only destination that requires `superseded_by`; supplying `superseded_by` for
any other destination is rejected. Replacement validation additionally requires that:

- the replacement Claim is not the original itself;
- it belongs to the same tenant;
- it is the current open version (`system_to` is absent);
- its status is `Verified` or `Contested`;
- its subject and predicate match the superseded Claim, i.e. it occupies the same fact slot.

These checks prevent cross-tenant references, pointing at a closed historical version, replacing a
settled conclusion with an unverified proposal, or silently changing semantics through another
fact slot. On success, the old Claim's system time is closed by the new commit, and history remains
readable by snapshot.

### 4.3 Promotion and Commit Boundaries

Promoting an observation to a Claim requires checks on observation status, target/shape, and Hook
decisions; the `KnowledgePromotion` hook stage can return allow, reject, or quarantine decisions.
Inputs that must be rejected return a stable error before commit, do not advance authoritative
state, and do not leave a misleading successful audit record. A successful commit persists
observation, evidence, Claim, audit, and outbox under the same commit sequence, and recovery
rechecks format versions and audit/outbox shapes.

---

## 5. Agent Memory: Four Kinds, TTL, Feedback, and Consolidation

### 5.1 Four Memory Kinds and Write Constraints

`MemoryKind` includes `Working`, `Episodic`, `Procedural`, and `Reflective`.
`MemoryWriteRequest` supports an optional ID, `agent_id`, JSON `content`, text, `source_digest`,
`provenance_ids`, `event_time`, `expires_at`, and `expected_version`. Key constraints in
`MemoryWriteRequest::validate` include:

- content is required; text is at most 1 MiB;
- `Working` memory must provide a future `expires_at`;
- non-`Working` memory must provide `source_digest` or at least one `provenance_ids` reference;
- `source_digest` must be a valid digest, and ID lists/identifiers are bounded.

A persisted `MemoryRecord` binds tenant, kind, Agent, content, text, source digest/references,
event time, expiry, `version`, `system_from` / `system_to`, `deleted`, and optional
`MemoryDerivation`. Memory updates advance versions and support idempotent key replay. `memories`
filters deleted and expired records; search runs on a fixed snapshot or `effective_at` with text
analysis, candidate budgets, and deadlines, returning explicit errors instead of partial results.

### 5.2 Memory TTL and Reclamation

`expires_at` is a hard write constraint for `Working` memory; other kinds may also carry an expiry.
The Engine's `memory_ttl.rs` and related work advance expiry cleanup in bounded atomic batches,
respecting deadlines, candidates, and memory budgets just like observation quarantine reaping. Read
paths filter expired records by current time or the requested `effective_at`, so expiry is both a
read semantic and a durable maintenance transition rather than the caller's responsibility.

### 5.3 Feedback, Principal Binding, and Append-Only Adjudication

Memory feedback is expressed by `MemoryFeedbackWriteRequest`, targeting:

- `Memory` (fixed `memory_id` and `version`);
- `Claim` (fixed `claim_id` and `system_from`);
- `Evidence` (fixed `evidence_id` and `commit_seq`);
- `QueryAnswer` (fixed `query_digest`, `answer_digest`, and `snapshot_seq`).

Signals include `Helpful`, `Unhelpful`, `Correct`, `Incorrect`, `TaskSucceeded`, `TaskFailed`,
`Harmful`, and `Duplicate`. Ordinary writes require `memory.write`; reviewed writes require
`memory.manage`. `MemoryFeedbackPrincipal` is constructed from the authenticated principal and
records actor subject, authority, `policy_generation`, and `security_context_digest`; the request
body has no privilege-bearing fields for these values. Only one record is allowed per
`(tenant, target, subject)`, at most 256 per target, and the catalog is read through bounded
ordered cursors.

Original feedback is immutable. `memory_feedback_adjudication.rs` appends reviewed adjudication
without modifying the original record: each feedback has at most 64 revisions, guarded by a double
CAS on revision and previous commit to prevent lost updates and ABA. The reviewer must differ from
the original actor, and Evidence must be unique, same-tenant, and present at the fixed commit head.
`active` restores the original signal, `invalidated` excludes both positive and negative signals,
and `revoked` removes only positive support while retaining negative blocking. `current` is an
O(1) latest projection; history is read with an exclusive revision cursor, and original records and
adjudication history are never overwritten in place.

### 5.4 Explicit Consolidation and Proof

`memory_consolidation.rs` and `memory_consolidation_plan.rs` restrict “forming a new memory from
memories” to explicit consolidation rather than background truth rewriting. The two implemented
entry points have distinct evidence requirements:

- **`derive_lesson`**: accepts only at least two current, non-deleted, non-expired `Episodic`
  versions from the same Agent, requires independent positive feedback, and rejects negative
  feedback from any source; the target kind is `Reflective`.
- **`reinforce_procedure`**: additionally requires `Procedural` sources, at least two independent
  positive subjects, reviewed positive feedback, a successful `ExecutionReceipt`, and reviewed
  Evidence.

The consolidation kernel reads the complete feedback set from the ordered catalog; callers cannot
hide adverse records by omitting IDs. Results bind exact source memories, the full feedback set,
policy ID/version, and proof digest (`MemoryDerivation`), and can be checked through replay/receipt.
Consolidation does not mutate original memories and does not promote a single feedback item or
source directly into a conclusion.

---

## 6. Semantic Layer: Context, Shape, Ontology, ProjectionSet

### 6.1 Safe Profiles and Canonical Truth

The semantic layer converts external JSON-LD documents into deterministic, verifiable, versioned
canonical truth, then produces typed rows through generational projection. It does not access the
network or execute scripts/arbitrary rules on transactional paths. Context, Shape, Ontology, and
Projection are tenant-scoped, content-addressed, and append-only. Current public profile constants
are:

- `SEMANTIC_PROFILE = "cognivium-jsonld-safe-1"`;
- `ONTOLOGY_PROFILE = "cognivium-ontology-safe-1"`;
- `PROJECTION_PROFILE = "cognivium-projection-safe-1"`.

Context processing profiles evolve from safe-1 to safe-6 and pin historical behavior through
`ProcessingProfile`: safe-2 to safe-6 support single `@graph`/`@language` containers; safe-3 adds
graph-scoped node merging; safe-4 adds text direction; safe-5 distinguishes term language reset;
and safe-6 adds typed literals. Shape documents preserve compiler versions core-1 through core-5:
new registrations use the current version, historical active rules replay with their registered
generation, and old rules are not rewritten automatically.

Default `SemanticLimits` are: 1 MiB max document, depth 64, 100,000 nodes, 4,096 terms, and
100,000 values. All checks use checked arithmetic; overflow, malformed input, unknown fields, and
structures that cannot be represented losslessly fail closed. The current safe profile rejects
remote Contexts, `@import`, recursive definitions, blank nodes, reverse/list/set/index containers,
and unknown keywords. Canonical datasets are represented as sorted expanded named-node JSON.

### 6.2 Context and the Schema Catalog

Registering a Context checks size/depth/node/term limits, forbids remote references and
redefinition of security fields, compiles term definitions (IRI, type mapping, language, language
reset, direction, container, prefix, protected), detects duplicate IRIs, alias conflicts, and
recursion, and stores the canonical document, compiled digest, and content digest. New content
under the same `context_id` produces a new generation without overwriting history. Document
ingestion must explicitly reference a registered hash; inline or remote `@context` in a document
is not an authorization source. Outputs include expanded/flattened representations, canonical
bytes, dataset digest, Context generation, and processing profile.

Engine modules such as `context_registration_memory.rs`, `shape_set_registration.rs`,
`shape_set_activation.rs`, `ontology_registration.rs`, `ontology_activation.rs`,
`projection_set_registration.rs`, and `projection_set_activation.rs` bring registration, compiled
proofs, generations, activation facts, and outbox records into durable commits. Activation uses
CAS with `expected_active_generation`; switching back to an old generation is also an explicit CAS
activation and cannot silently rewrite the committed generation of historical documents.

### 6.3 Shape, Ontology, and Projection

**Shape** uses stable JSON DTOs for node shapes and direct property paths, supporting `minCount`,
`maxCount`, `datatype`, `nodeKind`, `minLength`, `maxLength`, `minInclusive`, `maxInclusive`, `in`,
`hasValue`, and `closed`. All constraints are conjunctive on the same focus node; validation
reports list shape, path, constraint, severity, and safe messages per violation. Loose field or
comparison behavior of older core versions is restored by the original compiler; recovery fails
closed if the compiler version is unknown or the compiled proof does not match.

**Ontology** allows only `subClassOf`, `subPropertyOf`, `domain`, `range`, and explicit aliases on
named IRIs. Registration detects cycles, bounds edges, and produces a deterministic transitive
closure and digest. Limits are 10,000 axioms, 100,000 closure edges, 1,024 inference depth, and
100,000 derived statements. Derived statements record the derivation rule, premise IDs, ontology
generation, and commit sequence; derived data is rebuildable, cannot overwrite original Claims, and
is not silently included in canonical export.

**Projection** maps canonical IRIs to target kind/field/datatype/cardinality, supporting at most
1,024 rules, 256 fields per rule, 10,000 rows per document and per shadow generation, and 100,000
extracted values; durable build payloads are bounded by the WAL frame limit. New rules first run a
shadow build on a fixed snapshot; validation failure does not modify canonical truth, and a failed
generation cannot be activated. Activation and rollback reuse the generation catalog state
machine; typed rows can read the active or an explicit A/B generation, while original canonical
nodes and Context/Shape/Ontology/Projection generations and dataset digest remain readable.

### 6.4 Document Transactions, Reads, and Export

`POST /v1/semantic/documents` validates against registered Contexts and active
Shape/Ontology/Projection before commit. Shape/inference failures occur before WAL; Projection
failure does not corrupt canonical truth. Successful writes persist canonical truth, derivation
proofs, and projection state. Read endpoints return canonical representation and generation proof;
`/derived` returns ontology derivations visible at a fixed snapshot; `/projections/{id}/rows`
returns typed rows for the active or an explicitly selected generation.

`semantic_export.rs` first pins the historical document, snapshot, and the Context hash/generation
committed with it, then converts outside the lock into compacted JSON-LD or sorted N-Quads. Export
recomputes stored expanded canonical JSON, dataset digest, processing profile, and output digest,
and checks reverse expansion with the same Context; any mismatch in canonical bytes or digest
fails. N-Quads accepts only named nodes that map losslessly and stably rejects anonymous nodes,
nulls, invalid languages, or compound datatypes without dropping facts. HTTP responses carry exact
Content-Length, `private, no-store`, and proof headers; the default output limit is 4 MiB,
requestable from 1–64 MiB, with an absolute deadline of 1–30,000 ms. Limit rejection returns a
retryable error without a partial formatted body. In the current bearer model, schema management
is tenant-scoped; independent schema-admin/RBAC is not implemented, and a tenant key must not be
treated as proof of separation of duties.

---

## 7. Identity, Tenant, and Authorization Model

### 7.1 API Actions and the Replaceable Authorization SPI

The API defines 30 action capabilities (`Action::ALL`) spanning metrics, knowledge, schema,
semantic, resource, memory, provenance, receipt, event, query, retrieval, index, audit, deletion,
replication, retention, and security policy. Each Action has a stable string name, bit flag, and
resource domain—for example `knowledge.read`, `schema.manage`, `memory.manage`, `query.execute`,
`deletion.govern`, `retention.manage`, and `security.policy.manage`.

`AuthorizationProvider` is an object-safe, `Send + Sync` injected SPI; `router_with_authorizer`
does not bind a concrete token format. `AuthorizedPrincipal` carries at least tenant, subject,
effective capabilities, constraints, and policy generation. Each business handler extracts its
Action with `FromRequestParts` before parsing the single JSON body. When authentication fails,
the action does not match, or context constraints are unsatisfied, a 401/403 is returned before
even a malformed or oversized body is parsed, preventing body-parsing side channels. Error
responses carry `WWW-Authenticate: Bearer` (on 401) and `Cache-Control: no-store`, and do not echo
provider internals. Requests may pass normalized purpose and workspace headers with bounded length;
tenant comes only from the principal and cannot be overridden by body, query parameters, or path.

### 7.2 Short-Lived Capabilities and Trust Snapshots

`VerifiedCapability` in `crates/auth-token` represents a short-lived capability that passed
framing, signature, issuer, audience, and temporal validation. It contains issuer, subject, tenant,
audiences, capabilities, resources, workspaces, purposes, issued/not-before/expiry times,
`policy_generation`, workspace/purpose-required flags, and trust digest.
`VerifiedCapability::authorize(capability, resource, workspace, purpose)` checks capability set,
resource constraint, workspace constraint, and purpose constraint; API-specific action/resource
vocabularies are mapped by the caller, keeping the crate dependency-neutral. `TrustSnapshot` holds
issuer policies and supports `verify_at` and `revalidate_at` with checks for time boundaries,
clock skew, minimum issued-at time, and audience. Sensitive constraints are redacted in `Debug`.

### 7.3 Object Policy Kernel

`crates/policy` provides an immutable, tenant-local, default-deny policy kernel with deny
precedence. `PolicySnapshot` binds tenant, generation, and configuration digest. `RequestContext`
and `ResourceView` are deliberately not deserializable from untrusted HTTP payloads; identity,
capabilities, `policy_generation`, and resource kind/workspace/owner/classification/source/labels
must come from a trusted adapter.

- **Object kinds**: `ObjectKind` includes `SecurityPolicy`, `Claim`, `Evidence`, `Observation`,
  `Resource`, `Entity`, `Artifact`, `Chunk`, `Memory`, `Relationship`, `Provenance`, and
  `ExecutionReceipt`.
- **Matching and denial**: rules match exactly on tenant, subject/Agent, purpose, workspace,
  action, resource attributes, and labels; a missing required attribute cannot match. Any matching
  deny rejects immediately, and allow cannot override deny.
- **Fields and whole objects**: row-level grants are separate from field/whole-object
  authorization. `authorize_field` checks one field; `authorize_entire_object` requires a matching
  allow-all and no matching deny (including a single-field deny). Partial writes must check every
  changed field while the atomic adapter preserves the rest.
- **Relationship authorization**: in addition to its own grant, a relationship object must prove
  authorization and `(kind, id)` identity for both actual endpoints; a readable object cannot
  substitute for an unreadable endpoint. `RelationshipView` describes direction explicitly.
- **Budget and errors**: `EvaluationBudget` shares an absolute monotonic deadline and remaining
  steps; rule, field, label selector, and evaluation work can exhaust the budget and reject
  partial allows. Evaluation performs no allocation, network, or I/O. `PolicyError` is a closed
  error set, and `Debug` does not expose identities, label values, or policy text.

### 7.4 Dual-Subject Approval and Separation of Duties

High-risk governance actions use dual-subject approval: `AuthorizationProvider::authorize_pair`
verifies initiator and approver together. Deletion legal-hold establishment/release requires the
primary `Authorization` and a sensitive approval header; both are authenticated independently and
must belong to the same tenant and `policy_generation` with distinct subjects. `writer`, `operator`,
and legacy owner shortcuts do not automatically receive `deletion.govern`; explicit allow,
`deletion_governor`, or the newer extended owner is required. Approval context produces a canonical
digest bound to the durable audit subject and deletion ledger operation. The request reason is
used only for a BLAKE3 digest and is not emitted in plaintext by request `Debug`, client Transport
`Debug`, audit, outbox, or responses.

---

## 8. Transport, Policy Floor, and Object Security Anchor

### 8.1 TLS 1.3, mTLS, and SPIFFE Session Identity

`crates/transport-tls` provides bounded TLS 1.3 material, limits for connections/handshakes/
certificate chains/CRLs/private keys/config, hot-reloadable snapshots, admission policy, and
revocation handling. `TransportSession` records material generation, optional `SpiffeId`, and leaf
certificate fingerprint; `server_authenticated` means server-only authentication, while
`is_mutual_tls()` is true when a client identity is present. `SpiffeId::parse` checks the
`spiffe://` prefix, trust domain, and path segments, rejecting empty segments, `.`/`..`, and
invalid characters, with a maximum length and redacted `Debug`.

`extract_workload_identity` parses workload identity from a leaf certificate and allowed trust
domains to produce a session. `ReloadableTls` publishes immutable snapshots and leases the current
material generation; `TransportPolicy` and revocation logic govern admission. API data-query and
resource-point authorization paths can bind the transport session to request authorization (for
example `authorize_data_query_with_transport`), tying session identity, policy generation, and
object grants together. Missing or mismatched binding is rejected rather than falling back to a
looser mode. Full production entry-point wiring and deployment certification of the transport
crate remain subject to their verification records.

### 8.2 Independent Policy Floor

`crates/policy-floor` defines an operator policy authority independent of database data and backup
lifecycle. Request paths read immutable, lock-free published cache snapshots and perform bounded
lookups; they do not stat/read/network or wait for writers on the request path, and a trusted host
refreshes the source separately. `PolicyFloorProvider` supplies the current `PolicyFloor` (catalog
generation, catalog digest, per-tenant high watermarks, security-state floor, and so on) and
expiry/failure semantics; `PrivateFilePolicyFloors` and other implementations reuse stable
identity, private permissions, and bounded reads.

Sources are bounded by 1 MiB, 4,096 tenants, and a maximum 30-second freshness. Overall generations
and per-tenant high watermarks are monotonic; rollback, digest drift, and revival of old receipts
are forbidden. Expired sources, refresh failure, poisoning, missing tenants, generation mismatch,
or failed successor checks fail closed. Old and new catalogs and reader leases are charged against
the shared budget together. The floor binds only policy documents; later label revocation must also
bind the current security-state generation/commitment, so “policy unchanged” cannot be mistaken for
“authorization unchanged”. The source trusts the operator and is not a remote signing service,
KMS/HSM, or hardware rollback proof; it cannot defend against an operator/root rolling back both
the database and the external policy source.

### 8.3 Object Security Anchor, Leases, and Succession

`src/engine/object_policy/` implements durable object-policy publication/activation, security-anchor
bootstrap/activate, object security-state heads, active policy/security leases, maintenance, and
succession. `ObjectSecurityState` exposes generation, digest, labels root, and commit sequence.
`ObjectSecurityAnchorAuthority`, `ObjectPolicyPrincipal`, and
`ObjectSecurityAnchorBootstrapAuthority` restrict trusted-host initialization and binding;
ordinary user principals cannot fabricate anchors or capabilities.

`ActiveObjectPolicyLease` and `ActiveObjectSecurityLease` recheck current generation/digest,
database instance, source epoch, and deadline when reading object policy or security state;
`verify_current` and `security_state` revalidate before publishing results. Policy/identity/
security/control catalogs have separate generation semantics, and the security head binds tenant,
previous chain, commit, policy digest, and label commitments with a versioned domain digest.
Recovery, checkpoint, and backup recompute the same transition without side-channel state.
`succession` prepares and verifies object security succession proofs; history maintenance reads and
publishes chunks through bounded cursors, byte, and I/O budgets, while the old generation must
still satisfy lease and proof constraints before switching.

**Current open gates**: the full trusted label write path, WAL operations for real label
revocation, enforced policy wiring across all management/data/query/field/relationship/paging/
network entry points, and complete consumption of strict security leases are not finished. The
corresponding verification records explicitly mark full ABAC and full-product `execution_ready` as
false. This section's implementation description must therefore be read together with those open
gates; passing policy-kernel or local object-policy tests is not full-product enforcement.

---

## 9. Hooks, Trust, Deletion, and Retention Governance

### 9.1 Signed Hook IR and Five-Stage Decisions

`crates/hook-ir` defines a signed, bounded, deterministic database Hook expression IR with no
database, filesystem, network, or callback access. Limits are 16 KiB per rule, 64 clauses, 256
value bytes, 128 trust roots, 64 bytes for key ID/route/audit tag/derived ID prefix, and 128 bytes
for query ID prefix. A rule carries tenant, key ID, generation, optional previous generation/
digest, stage, expiry, failure policy, conditions, and action; verification uses domain-separated
signatures, and the `Revoke` action supports revocation.

The five stages are:

- `ResourceWrite`: allow/reject resource writes, derive resource IDs, canonicalize resource list
  fields;
- `ResourceTrigger`: resource event triggers, audit tags, and outbox routing;
- `KnowledgePromotion`: allow/reject/quarantine knowledge promotion;
- `Query`: execute/audit-required decisions, row-limit tightening, primary ID prefix, and query
  auditing;
- `Event`: outbox routing.

`FailurePolicy` distinguishes `Reject`, `Quarantine` (only for knowledge promotion), and
`FailClosed`. Rule validation checks stage/action compatibility, format, tenant, expiry,
generation, previous digest, parse budgets, and field bounds. Expired or revoked rules cannot
continue to allow actions. Audit and outbox records carry a `RuleStamp`; historical replay
revalidates with the commit-time rule generation rather than reinterpreting history with current
rules.

### 9.2 Trust Snapshots and Transitions

`hook_trust.rs` and `crates/hook-ir/src/trust_transition.rs` maintain Hook trust authority:
`TrustedKeys` holds operator roots and tenant keys; `TrustSnapshot`/`HookTrustSnapshotV2` bind
generation and digest; `TrustLineage` and `TrustHead` record accepted heads and the previous chain;
`TrustTransitionDocument` (limited to 4 KiB) describes previous key, next key, next-key digest,
catalog digest, and generation transition with a domain-separated signature. Migration, prepare,
and harden plans (`HookTrustSnapshotPlan`) require monotonic generation, verifiable previous chain,
expected authority/trust domain, and no downgrade; unverifiable or expired targets are rejected.
The database side owns durable publication, authorization, and recovery fencing; the IR crate only
validates operator-supplied roots and signatures and does not claim durable publication itself.

### 9.3 Governance Commit and Deletion/Retention Cooperation Path

The diagram below summarizes the main path from an authorized request to durable state, cleanup,
and archiving. Concrete entries may trim steps for resources, knowledge, memory, semantics, or
management operations, while preserving the boundary of “pre-commit decisions, same-transaction
evidence, replay after recovery”.

```mermaid
flowchart LR
  REQ["Business or management request"] --> AUTH["Action extractor + AuthorizationProvider"]
  AUTH --> CAP{"Capability / tenant / context constraints"}
  CAP -->|Denied| DENY["401/403 or stable governance error"]
  CAP -->|Allowed| POL{"Object policy / security anchor / policy floor"}
  POL -->|Denied or expired| DENY
  POL -->|Allowed| HOOK{"Hook rule for the stage"}
  HOOK -->|Reject / quarantine| STOP["Reject before commit or enter quarantine/review state"]
  HOOK -->|Allow / route / tag| TX["Commit: domain change + AuditEvent + OutboxEvent"]
  TX --> STATE["WAL / durable authority / recovery replay"]
  STATE --> DEL["Deletion ledger / legal hold / retention obligations"]
  DEL --> SWEEP["Bounded cleanup + registered proof provider verification"]
  SWEEP --> PROOF["Domain proof / revision commit / retry schedule"]
  STATE --> QA["Query audit pages / outbox paging"]
  QA --> ARC["Local archive staging -> S3 Object Lock delivery"]
```

### 9.4 Deletion Ledger, Legal Hold, and Cleanup Proof

`crates/deletion-api` defines deletion intent, target references (`Artifact`, `Chunk`, `Claim`),
target digests, revisions, domain obligations, proof requests/receipts, and a provider registry;
format versions, unknown fields, and target counts (maximum 100,001) are validated. A deletion
record is not a single deletion flag but a durable ledger with tenant, deletion ID, exact target
version/system time, and revision. Revision advancement requires the matching predecessor,
preventing concurrent cleanup from bypassing hold or reusing old proofs.

Legal-hold establishment and release (`deletion_ledger/hold.rs`) commit against exact ledger
revision and commit sequence and require `DeletionGovernanceApproval`: initiator and approver must
differ, belong to the same tenant and `policy_generation`, and bind a canonical context digest.
Requests carry `expected_revision` / `expected_revision_commit_seq`, and the idempotency key is
derived from the request digest. The reason is represented only by a digest and never appears in
plaintext in `Debug`, audit, outbox, or responses. Hold establishment and release are recoverable
ledger revisions and cannot be overwritten by stale or unapproved requests.

Physical cleanup is two-level: `deletion_ledger/reconcile.rs` calls a registered
`DeletionProofProvider` on a fixed authoritative snapshot, verifies the proof, and commits the
acknowledgement by CAS only if the authoritative head is unchanged; if a new commit intervened,
the old proof is rejected. `deletion_ledger/worker.rs` runs bounded `run_deletion_sweep`: it selects
due obligations by deletion domain, cutoff, and pages, constrained by max pages (262,144), actions
(65,536), retries, bytes, candidates, and deadline (up to 300,000 ms). Failures are rescheduled
with backoff and a `DeletionSweepReceipt` is retained; partial cleanup is not reported as complete.
Proof providers are registered by deployment; the boundary between built-in logical proofs and
physical-domain proofs is defined by the provider contract. The local database does not fabricate
external media erasure or compliance signatures.

### 9.5 Retention Governance

Retention is adjacent to, but distinct from, deletion and legal hold: artifacts may carry
`retention_until` and `retention_class`; `retention_catalog`, `retention_runtime`,
`retention_projection`, `retention_control`, and `artifact_retention*` manage retention records,
generations, projection, control plane, and bounded workers. An artifact whose retention period
has not elapsed or that is still referenced by readers, backups, or holds does not disappear merely
because a cleanup scan ran. `retention.read` / `retention.manage` control retention queries and
management; the retention catalog has size, entry, paging, and budget limits, and recovery/upgrade
validates generation formats. Deletion ledger and retention record revisions in the same tenant
and commit-sequence space, while external retention policies, tickets, and WORM proofs remain
deployment and compliance boundaries.

---

## 10. Audit, Outbox, and Current Boundaries

### 10.1 Same-Transaction Audit and Outbox

`AuditEvent` records ID, tenant, action, subject, object IDs, outcome, timestamp, `commit_seq`, and
optional `AuditHookTag` (rule stamp and optional tag). `OutboxEvent` records ID, tenant, event type,
aggregate ID, commit sequence, creation time, and optional `OutboxHookRoute` (rule stamp and
optional route). Knowledge, contradictions, memory feedback, semantic catalog activation,
deletion, and security-policy management/business records bind domain changes, audit, and outbox
in a durable envelope. Recovery code checks tenant, commit sequence, action/event type, object
identities, and format version, preventing “business succeeded but audit was lost” or “replay
produced a different event”.

Hook stages `ResourceTrigger`/`Event` may tag audit and decide outbox routes; `RuleStamp` lets
historical records know which rule decided them at which time. Outbox paging/reading and
acknowledgement are controlled by bounded cursors and `event.read` / `event.ack`; `delivery_log`
stores delivery-related records. External delivery failure does not roll back committed business
data, but leaves replayable events and an explicit failure state for retry/operations.

### 10.2 Query Audit Pages and Archiving

Query Hook audit actions require content-free audit pages. `src/engine/query_audit.rs` defines
`QueryAuditBasis`, atomic or streaming pages, page ordinal and execution ID binding, audit-rule
generation checks, and durable replay. At commit it checks that the rule is valid at commit time
and is still a Query audit action, and verifies tenant, subject, action, page identity, and commit
sequence consistency. `query_audit_history` is bounded by 256 rows, 16 MiB materialized bytes, and
a 30,000 ms deadline, reading through ordered cursors without writing query text or result row
values into audit.

`crates/audit-archive` stages Query audit page batches locally; `export_once` continues from the
durable archive cursor, limits pages to 1–1024, and reports the processed sequence and whether more
remain. Its documentation explicitly states that local staging is not WORM storage or a
source-authenticity proof. `crates/audit-archive-s3` adds S3 Object Lock delivery and a delivery
ledger on top of local staging; the deployment contract requires Object Lock/versioning and
Compliance retention on the bucket, SSE-KMS, restricted IAM, checksums, and exact key/version
verification. Archived objects currently contain only Query audit page summary metadata; other
audit categories remain to be integrated, and local validation is not real cloud bucket acceptance.

### 10.3 Test Support

- **Domain state machines**: Claim lifecycle/batch transitions, replacement constraints,
  contradiction open/resolve envelopes, observation quarantine and expiry batches, and deletion
  ledger revision/hold/sweep scheduling cover positive paths, illegal edges, expected-version
  conflicts, idempotent replay, and durable recovery.
- **Semantics and schemas**: canonical JSON/Context/Shape/Ontology/Projection cover ordering,
  duplicates/cycles, boundary expansion, budgets/recursion, historical profile recovery,
  cross-tenant invisibility, failed shadow build non-publication, CAS activation/rollback,
  WAL/checkpoint/backup proof consistency, and byte-exact compacted JSON-LD/N-Quads export with
  1-byte-short protection.
- **Identity and policy**: the policy kernel covers allow/deny, field truth combinations,
  whole-object and relationship-endpoint grants, evaluation budgets, and malformed/unknown config
  rejection. API authorization covers action/body ordering, purpose/workspace, 401/403 headers,
  policy generation, and dual-subject approval. Policy floor covers missing/expired sources,
  refresh failure/poisoning, generation and security-state binding, and concurrent snapshots.
- **Hooks/deletion/audit**: Hook IR covers signatures, expiry, revocation, stage/action mismatch,
  budgets, and historical replay. Deletion covers dual-subject approval before body parsing,
  reason redaction, hold revision CAS, provider races, and failure scheduling. Query audit and
  archiving cover atomic/streaming pages, replay validation, cursor continuation, and archive
  contracts.

### 10.4 Current Boundaries and Open Gates

The project is in **Production Preview**. The following boundaries must be read separately from
implemented capabilities:

- **Semantic standards scope**: only bounded JSON-LD/Shape/Ontology/Projection safe profiles are
  implemented; remote Contexts, blank nodes, arbitrary containers, full JSON-LD 1.1/Shape Core
  conformance, and general RDF dataset canonicalization remain outside implemented scope. N-Quads
  supports only losslessly mappable named nodes; ontology derivations do not silently enter
  canonical truth, and independent provenance graph export is not yet provided. Export has exact
  output/deadline bounds, but intermediate JSON trees, HTTP/TLS buffering, and client copies are
  not yet attached to an independent shared-memory owner; no claim of whole-process RSS bounds or
  physical HDD/native ARM64 performance certification is made.
- **Authorization and object policy**: full ABAC, enforced wiring across all entry points, the
  trusted label write path and label-revocation WAL, complete consumption of strict security
  leases, independent schema-admin/RBAC, and external approval/ticket integration remain open
  gates. Current verification records do not treat local policy-kernel passes as full-product
  security certification. Schema management is only a tenant capability under the current bearer
  model and is not proof of separation of duties.
- **Policy floor and trust boundary**: the independent source needs a trusted host to refresh it
  continuously; expiry or refresh failure within the 30-second freshness window closes the path.
  It does not defend against an operator/root rolling back both database and external source, and
  does not replace KMS/HSM, remote signing, or hardware rollback proofs. Durable publication,
  authorization, and recovery fencing of Hook trust transitions are shared with deployment
  processes; some query Hook/rewrite capabilities continue according to their progress records,
  and signed Hook IR existing does not mean every query entry point is fully hooked.
- **Deletion and retention**: the local deletion ledger, dual-subject approval, hold, retention,
  and bounded cleanup/proof checks are implemented, but external tickets, regulatory signatures,
  WORM audit, real physical media erasure, and cloud bucket acceptance across all deployments lie
  outside the local database's provable boundary. Cleanup cannot complete when a provider is
  unregistered or a proof mismatches. Retention periods and capacity/operations constraints still
  need deployment-specific evaluation.
- **Verification scope**: local L1/L2, cross-architecture compilation, and production-build records
  cannot replace full L3, full client/configuration matrices, real cloud bucket, and physical
  media certification. Failed, unexecuted, or ignored items remain recorded as such and must not
  be reported as passed. Specific status follows `README.md`, `docs/REQUIREMENTS_TRACEABILITY.md`,
  related design/verification documents, and the current repository implementation.

---

*This document focuses on the semantic and governance layer's responsibilities, implementation
mechanisms, and current boundaries. Specific configuration, error codes, gates, and verification
evidence follow the source code, related design/verification documents, and
`docs/wiki/ARCHITECTURE_OVERVIEW.md`, `docs/wiki/ENGINE_OVERVIEW.md`, and
`docs/wiki/RETRIEVAL_LAYER_OVERVIEW.md`.*
