# CogniviumDB Architecture Overview

> [**简体中文**](ARCHITECTURE_OVERVIEW.md) · **English**
>
> Evidence-first knowledge database for agents (Agent Knowledge Database, AKDB)
>
> This document summarizes CogniviumDB's layered architecture, core data flows, key
> mechanisms, and core characteristics, based on the code structure and design
> documents. Every module, trait, and path mentioned here has a corresponding
> implementation in this repository. The project is in **Production Preview**;
> capability completion and verification status follow Section 9, `README.md`, and
> `docs/REQUIREMENTS_TRACEABILITY.md`.

---

## 1. Design Background and Positioning

### 1.1 Why It Is Not "Just Another Vector Database"

What RAG and agent systems truly lack is not a one-off similarity search, but
**long-term memory that remains verifiable, traceable, and evolvable**. When an agent
makes a judgment from yesterday's logs and new monitoring data overturns it today,
the system must answer:

- **Where does a conclusion come from** — which source passage, byte range, or timecode supports it?
- **When was it true** — what are the business valid time and the system record time?
- **Who replaced whom on conflict** — which claims were revoked, and which remain unverified?
- **What must be recomputed** after a model, source, or rule changes?
- **Can graph, full-text, vector, temporal, and permission checks be queried jointly in the same snapshot?**

CogniviumDB's answer is to turn these questions into database-level abstractions:
**model knowledge as Claims with Evidence, record changes as a monotonic, recoverable
commit sequence, and make every retrieval path re-check against authoritative state.**
It does not think for agents or embed a workflow runtime; it provides the foundation
for "verifiable memory and evolving knowledge."

### 1.2 Three Delivery Forms

| Form | Entry point | Description |
|---|---|---|
| Embedded library | Rust crate `cogniviumdb`, C ABI (`crates/ffi`) | Embedded directly in an application process |
| Daemon | `cogniviumd` | HTTP/JSON v1 + gRPC `QueryService.StreamPages`, TLS/mTLS |
| Agent tool service | `cognivium-mcp` | stdio MCP Server; read-only tools by default, write/governance tools require explicit allowlist |

In addition, Rust / Go / Java / Python / TypeScript SDKs, an OpenAPI contract, and a
protobuf query contract let agents, RAG platforms, and enterprise knowledge bases
integrate with consistent semantics.

### 1.3 Design Goals

- **Correctness**: confirmed commits are not lost; query results bind knowledge, index, model, and policy versions.
- **Unification**: graph, full-text, vector, temporal, provenance, and permissions share canonical IDs and `commit_seq`.
- **Explainability**: every fact is linked to at least one locatable Evidence and can be traced to its source, time, and conflicts.
- **Evolvability**: supports proposal, verification, contradiction, supersession, expiry, revocation, recomputation, and history tracking.
- **Budgetability**: candidate counts, I/O, memory, and deadlines all have hard bounds; advanced indexes are conservative by default.
- **Larger-than-memory and continuous writes**: designed for a single knowledge space larger than RAM, with background maintenance not blocking queries.
- **Security and operability**: multi-tenancy, policy, audit, encryption, backup, recovery, and read-only replicas.

---

## 2. Overall Architecture

CogniviumDB uses a **Ports & Adapters** architecture: `server`/API and storage/index
algorithms are separated by stable SPIs; `engine` is the sole composition root and
injects implementations through registries. The workspace is split by responsibility
into multiple single-purpose crates, and CI validates dependency directions to forbid
cycles and reverse dependencies.

```mermaid
flowchart TB
  subgraph ACCESS["Access & Tooling"]
    HTTP["HTTP/JSON v1 (openapi.yaml)"]
    SQL["Restricted read-only SQL (POST /v1/query/sql, optional feature)"]
    GRPC["gRPC QueryService.StreamPages"]
    MCP["cognivium-mcp (stdio)"]
    SDK["Rust / Go / Java / Python / TypeScript SDK"]
    CFFI["C ABI (crates/ffi)"]
  end

  subgraph SERVICE["Service & Composition Root"]
    API["api: auth / limits / routes / error envelope"]
    ENGINE["engine: sole composition root / single committer / query coordination"]
    DAEMON["cogniviumd: serve / verify / checkpoint / backup"]
  end

  subgraph DOMAIN["Semantics & Governance"]
    KNOW["knowledge: Claim / Evidence / Observation / bi-temporal / contradictions"]
    MEMORY["Agent Memory: Working / Episodic / Procedural / Reflective"]
    SEMANTIC["semantic: Context / Shape / Ontology / ProjectionSet"]
    POLICY["policy / policy-floor / auth-token / transport-tls / audit"]
  end

  subgraph RETRIEVAL["Retrieval & Graph"]
    QUERY["query: bind / plan / optimize / execute / output verify"]
    FUSION["retrieval + ranking: multi-channel recall + deterministic RRF"]
    IDX["BM25 / vector ANN+quantization / learned sparse / graph / analytics / scalar-temporal"]
    IDXRUNTIME["index-runtime + index-catalog + index-artifact-local"]
  end

  subgraph STORAGE["Storage Kernel"]
    WAL["wal: segmented frames / checksums / recovery / archive"]
    STAPI["storage-api: prepare / publish / snapshot / checkpoint"]
    COL["storage-columnar / storage-delta / storage-local"]
    DUR["checkpoint / backup / recovery-pack / replication / retention / encryption"]
  end

  subgraph FOUNDATION["Resource Governance & Foundations"]
    GOV["resource-governor: parent-child memory ledger / device I/O admission & deadline scheduling"]
    BASE["common / types / scalar / integer-codec / interval / ordered-statistics / graph-topology"]
  end

  ACCESS --> API
  API --> ENGINE
  GRPC --> ENGINE
  MCP --> API
  SDK --> API
  CFFI --> ENGINE
  DAEMON --> ENGINE
  ENGINE --> DOMAIN
  ENGINE --> RETRIEVAL
  ENGINE --> WAL
  ENGINE --> STAPI
  ENGINE --> DUR
  STAPI --> COL
  RETRIEVAL --> IDXRUNTIME
  IDXRUNTIME --> STAPI
  DOMAIN --> GOV
  RETRIEVAL --> GOV
  STORAGE --> GOV
  WAL --> BASE
  STAPI --> BASE
  DOMAIN --> BASE
```

### 2.1 Core SPIs and Boundaries

| Port / SPI | Location | Responsibilities and boundaries |
|---|---|---|
| `StorageEngine` | `crates/storage-api` | `snapshot` / `prepare` / `publish` / `checkpoint` / `checkpoint_range`; `prepare` returns an invisible `PreparedWrite`, which can only be published after a durable WAL receipt |
| `DurableLog` (WAL) | `src/wal`, `crates/wal` | Versioned commit frames, segmented sealing, frame chains, and recovery; understands only commit envelopes, not business semantics |
| `IndexProvider` | `crates/index-api` | `provider_id` / `capabilities` / `validate` / peak-memory contracts and build/open interfaces; indexes return candidates only and never decide transaction visibility |
| `Analyzer` / `VectorAlgorithm` / `VectorQuantizer` / partitioning SPIs | `crates/index-api`, `analyzer-unicode`, `vector-*` | Text analysis, distance kernels, quantization, and coarse partitioning are replaceable and assembled via immutable registries |
| `IndexCatalog` + `index-runtime` | `crates/index-catalog`, `crates/index-runtime` | Generation state machine (building / ready / active / retired / failed), watermark gates, optimistic activation, and safe rollback; provider memory admission and residency contracts |
| `AuthorizationProvider` / `PolicyEvaluator` | `crates/policy`, `crates/policy-floor`, `crates/auth-token` | Authentication and authorization policy; `authorize_pair` binds dual approval to the same immutable provider lease and policy generation |
| `resource-governor` | `crates/resource-governor` | Process-wide parent-child retained-memory ledger, per-physical-device I/O admission and fair scheduling, RAII reservations |
| `transport-tls` | `crates/transport-tls` | TLS 1.3, mandatory mTLS, SPIFFE URI SAN extraction, and identity×tenant×subject×action intersections over immutable binding tables |
| Restricted read-only SQL adapter | `crates/sql-datafusion`, `src/api/sql_route.rs` | Optional `sql` feature; single read-only `SELECT`, isolated catalog and memory pool, host per-statement hard limits, reusing the same auth, tenant, and snapshot visibility boundary |

Structural constraints include:

- `common` depends on no other product crate; `types` depends only on `common` and serialization foundations.
- `query` and `engine` do not depend on concrete index implementations; `server`/`api` never read storage files or operate on indexes directly.
- Index runtime state is managed uniformly by `IndexRuntime`; `Engine` is unaware of files, pages, codecs, or concrete algorithm layouts.
- The workspace defaults to `unsafe_code = "forbid"`; only `crates/ffi` (C ABI) and
  `crates/vector-rabitq-kernel` (SIMD intrinsics gated by architecture checks) explicitly allow audited `unsafe`.
- Canonical bytes, public results, and recovery semantics remain consistent across
  architectures; acceleration implementations that fail their gates never enter the default path.

---

## 3. Core Data Model and Invariants

### 3.1 Knowledge Model

- **ExternalObservation**: external observations first enter an ingestion/quarantine area with provenance and trust metadata.
- **Evidence**: locatable evidence (Artifact, URI, content digest, byte/line range, timecode, etc.) that can bind an exact version.
- **Claim**: an atomic fact (subject / predicate / object, confidence, status) that can only reference locatable Evidence;
  status transitions cover proposal, verification, contestation, supersession, expiry, and revocation.
- **Contradiction**: structured conflict relations and resolution records (support / refute Evidence).
- **Agent Memory**: Working / Episodic / Procedural / Reflective memory with TTL,
  provenance, versions, tombstones, feedback, review, and consolidation.
- **Semantic layer**: tenant Context, Shape / Ontology, ProjectionSet, and export capabilities.

### 3.2 Key Invariants

CogniviumDB states correctness constraints explicitly as cross-component invariants rather than checks scattered across modules:

1. Before a strict success response reaches the client, the complete transaction frame is written and synced to stable media.
2. Only complete WAL frames with valid checksums and commit markers are visible; a partial tail frame is safely ignored, while mid-stream or sealed-segment corruption fails startup.
3. `commit_seq` increases monotonically; primary data, Agent Memory, audit, Outbox, and execution receipts share the same sequence.
4. Tenants come from the authenticated context, never the request body; cross-tenant objects never enter the candidate set.
5. The verified current view simultaneously satisfies Claim status, system snapshot, and valid-time constraints.
6. Every returned fact is linked to at least one locatable Evidence; vector similarity and text hits only produce candidate recalls.
7. Indexes are rebuildable derivatives of WAL state and can be dropped and rebuilt from authoritative state; an exact/authoritative fallback path is kept by default.
8. Tombstones, TTL, consumer cursors, and permission filters are re-checked against authoritative state and never rely on immediate reclamation by derived indexes.
9. Evidence with an Artifact ID binds the exact version and system start of a same-tenant Artifact before commit; later Artifact lifecycle changes cannot rewrite historical references.

---

## 4. Write Path and Crash Recovery

Writes use a "single committer + pre-allocated capability" model: validation, sequence
allocation, WAL append, and publication order are kept consistent by a single commit lock.

```mermaid
sequenceDiagram
  participant C as Client
  participant A as API / Auth
  participant E as Engine
  participant S as StorageEngine
  participant W as WAL
  participant I as IndexCoordinator

  C->>A: HTTP / gRPC / MCP / C ABI
  A->>A: authenticate, tenant context, size & complexity limits
  A->>E: request
  E->>E: field/confidence/evidence/vector validation + idempotency key (tenant, key)
  E->>S: prepare(MutationBatch) reserves the full delta candidate
  S-->>E: PreparedWrite (invisible, bound to instance & commit seq)
  E->>W: append transaction frame (incl. audit & outbox) and sync
  W-->>E: durable receipt + commit_seq
  E->>S: publish(PreparedWrite, receipt)
  E->>I: record IndexDelta & watermark (async derived-index sync)
  E-->>A: commit_seq / result
  A-->>C: success response
```

Key points:

- **Requests failing admission never pollute the verified view**: they return rejected / review responses.
- **Idempotency keys are scoped to `(tenant, key)`**: replay returns the original result without creating a new commit.
- **WAL frame format**: `magic | version | flags | payload_len | payload(JSON) | crc32 | commit_marker`,
  with little-endian integers; the Manifest is published atomically via temp file + sync + rename + directory sync.
- **Recovery**: validate the sealed-segment chain and checkpoint first, then replay WAL from after the watermark;
  only an incomplete frame at the tail of the current segment is tolerated.
- **Storage publication**: immutable segment staging, atomic Manifest switches, and startup sealing all go through the device governor;
  index artifacts publish immutable generations from an isolated staging directory and verify identity, digest, length, and directory set before opening.
- **Backup, recovery packs, replication, encryption, and Retention**: reuse the same commit sequence and device capacity ledger;
  recovery packs use a streaming two-pass coordination protocol, and Retention builds derived projections via external sort and governed workspaces.

---

## 5. Read Path and Retrieval

### 5.1 Fixed-Snapshot Multi-Channel Retrieval

Queries pin a `snapshot_seq` and perform multi-channel candidate recall, fusion, and
authoritative re-check under the same snapshot, permissions, and budget.

```mermaid
flowchart LR
  Q["Query request"] --> P["Parser / Binder / Policy Rewrite"]
  P --> PLAN["Logical & Physical Plan"]
  PLAN --> RECALL["Multi-channel recall"]
  RECALL --> BM25["BM25 full-text"]
  RECALL --> VEC["Vector exact / ANN + quantized rerank"]
  RECALL --> SPARSE["Learned sparse SPLADE"]
  RECALL --> GRAPH["Graph adjacency / analytics"]
  RECALL --> SCALAR["Scalar / range / temporal"]
  BM25 --> FUSE["Deterministic RRF fusion (ranking)"]
  VEC --> FUSE
  SPARSE --> FUSE
  GRAPH --> FUSE
  SCALAR --> FUSE
  FUSE --> CHECK["Authority re-check: tenant/permission/status/bi-temporal/evidence"]
  CHECK --> OUT["Output verification + paging / streaming encoding"]
  OUT --> ANS["verify-answer / GraphRAG evidence bundle"]
```

- **Fixed snapshot**: all candidates and final results bind the same `snapshot_seq`; concurrent writes never contaminate the query.
- **Channels rank, never add raw scores**: BM25, dense, learned-sparse, graph proximity, and other channels
  run deterministic RRF in `crates/ranking`; exact entity rules act as bounded supplements with explicit provenance.
- **Indexes are derivatives**: paged BM25, paged/quantized vectors, learned sparse, and graph analytics artifacts are managed by generation;
  activation requires watermark sync, strong-digest verification, and `FullArtifact` scrub, with rollback on failure.
- **Exact fallback**: Raw pages, the exact vector oracle, and authoritative fallback stay the default; advanced ANN/quantized indexes are explicitly built and activated.
- **Transparent degradation**: budget exhaustion returns `truncated` with reasons; optional channels missing in `strict` mode fail the query,
  and only explicit `best_effort` allows continuing with reasons — never bypassing permission or evidence checks.
- **Answer verification**: `verify-answer` and GraphRAG evidence bundles re-check missing evidence, conflicts, or degradation before output,
  returning structured explanations instead of dressing the top similarity hit as fact.

### 5.2 Restricted Read-Only SQL Queries

Through the optional `sql` feature, the system provides a controlled analytical entry
point `POST /v1/query/sql` (and embedded `Database::query_sql`), reusing existing
`query.execute` authentication, tenant context, and snapshot visibility:

- **Read-only and isolated**: accepts a single `SELECT` only; rejects DDL/DML, `SET`, `COPY`, `INTO`, file and table functions,
  `information_schema`, multiple statements, and external cross joins. Each statement uses a fresh catalog, single-partition execution, an isolated memory pool, and no disk spill.
- **Authorized relations only**: callers can query only registered snapshot tables already pruned by tenant and permissions (`claims`, `resources`,
  and, when explicitly authorized, `graph_edges`, `retrieval_hits`, `claim_evidence`), whitelisted aggregate functions, and temporal statistics table functions;
  SQL cannot switch databases or tenants, read files, or change session parameters.
- **Host hard limits**: SQL text, input Arrow bytes, execution memory pool, output arrays/JSON, returned rows, candidates,
  join count (bounded equi-joins), and timeout are all constrained per statement by the host; exceeding a limit fails rather than returning partial results, and never presents the first pages as full statistics.
- **Pushdown and authority re-check**: equality point lookups, set/range/prefix candidates, counts, and ordered identity directories may provide hints from native indexes/directories,
  while SQL predicates, tenant, version, bi-temporal constraints, and object policy are still re-checked before delivery; plans that cannot prove equivalence or unsupported historical versions fall back to the generic path.
- **Optional dependency**: default builds do not load DataFusion; when enabled, SQL remains within the same auth, audit, and resource-governance boundaries.

### 5.3 Compact and Succinct Data Structure Optimization

To control index size, page count, I/O amplification, and resident memory, the storage,
index, and foundation layers employ several compact/succinct data structure techniques:

- **Bit-packing and integer block codecs**: `integer-codec` provides 128-value FOR-BitPack/Raw64 blocks, per-block dual CRC, and
  typed adapters, avoiding machine-word inflation for many fixed-width or monotone integer columns.
- **Ordered encoding and incremental representation**: paged inverted indexes use delta-coded position tables with bounded overlays;
  full-text/sparse/vector pages use fixed-width, versioned containers to reduce decode allocations and duplicate materialization.
- **Vector quantization and bit-planes**: FP16/BF16/SQ8, PQ8/OPQ8, and RaBitQ 1/4/7-bit (including extended bit-planes and graphs)
  compress high-dimensional vectors into compact candidate codes; codes serve only candidate recall, while final distances are reranked from FP32 authority.
- **Compressed adjacency and topology**: graph and graph-analytics data store edge tables as contiguous CSR/CSC slices with deterministic dense ordinals,
  avoiding hash-table and pointer overhead for traversal and locality-sensitive access.
- **Path compression and augmented structures**: `authenticated-map` uses a compressed binary radix tree; `ordered-statistics`
  and `interval` use augmented AVL trees with subtree aggregates/max-endpoints so prefix, range, and temporal-interval queries stay `O(log N + K)`;
  `membership`'s 12-bit blocked Bloom filter is used only for fast negatives, never as authority.
- **Systematic succinct optimization**: the repository treats ordered keys, monotone sequences, bitmaps, and governed page access as shared foundation capabilities,
  applied to row-group directories, page locations, vector routes, graph adjacency boundaries, and posting IDs. The current performance branches validate
  incrementally against measured hot paths: compact resident row-group directories for immutable columnar segments (restart-point full keys with prefix compression,
  fixed-width/local FOR and blocked Elias-Fano, per-block selection retaining the original representation), vector route and partition directories, CSR/CSC adjacency boundaries,
  BM25/learned-sparse long postings, and workload-specific structures such as LOUDS and Wavelet Matrix; only implementations whose full cost, correctness, and media gates pass
  enter the default path, while persistent formats and public semantics stay unchanged.

---

## 6. Resource Governance, Security, and Operability

### 6.1 Resource Governance as a First-Class Concern

- **Parent-child memory ledger**: `crates/resource-governor` establishes a process-wide retained-memory parent pool;
  Engine, Storage, WAL recovery, index runtime, streaming page sessions, encoders, and client responses derive child pools;
  reservations live as long as non-copyable capabilities and are returned on release.
- **Admission before allocation**: memory peaks, index build/open, decode extents, and page encoding are checked and reserved before allocation;
  backpressure and content corruption keep distinct error semantics.
- **Device I/O admission and scheduling**: per-physical-device I/O queues are shared; commit/recovery, interactive reads, maintenance, and bulk jobs
  use bounded weighted round-robin; earliest deadline plus slack forms the eligible window, with low-overhead selection structures.
- **Absolute deadlines and cancellation**: every operator, scan, streaming page session, backup, and recovery shares the same deadline and resource budget.

### 6.2 Runtime Security

- Tenant context comes from authentication results; `policy` / `policy-floor` provide policy evaluation and the current policy source;
  `auth-token` supports signed capability tokens; `transport-tls` provides TLS 1.3, mTLS, and SPIFFE identity binding,
  using generation gates during hot reload to prevent old long-lived connections from bypassing revocation.
- Audit, Outbox/CDC, and retention projections share the commit sequence; sensitive fields are redacted by default, and errors/logs never leak keys or paths.
- `private-file` centralizes private-file permissions, symlink checks, and stable identity verification; related security boundaries are constrained by dedicated verifications.
- MCP exposes read-only tools by default; write and governance tools require an explicit allowlist and are constrained by immutable approval snapshots and idempotency keys.

---

## 7. Core Characteristics

### 7.1 Evidence-First Knowledge Semantics

Claim, Evidence, Observation, Contradiction, bi-temporal reads, and answer verification form a complete semantic constraint set:
every fact must be locatable, time-traceable, and conflict-explainable, with `verify-answer` and GraphRAG checking evidence before output.
This lets the database carry audit-grade memory that answers "why was this judgment made at that time," not just a retrieval ranking.

### 7.2 A Single Monotonic Commit Sequence Unifies Knowledge and Operations

Knowledge changes, Agent Memory, audit events, Outbox/CDC, execution receipts, and resource publications share `commit_seq`.
With segmented WAL, checkpoints, backups, recovery packs, encryption, and read-only replica seeds, it provides database-grade recovery and incremental consumption.

### 7.3 Bi-Temporal Semantics and Fixed Snapshots

Business valid time is separated from system record time, supporting current views, historical views, and fixed-commit snapshot reads;
when new evidence revises current conclusions, the full context of a past judgment can still be reconstructed.

### 7.4 Governed Multi-Channel Retrieval With Rebuildable Derivative Indexes

Full-text (eager/paged BM25), vector (exact oracle / ANN / quantized rerank / learned sparse), declarative graph and graph analytics,
scalar/range, and temporal statistics cooperate under the same tenant, permissions, snapshot, and resource budget; any index can be
rebuilt, activated, rolled back, and scrubbed by generation, with an exact authoritative path by default and failures never disguised as correct results.

### 7.5 Restricted Read-Only SQL Analytical Interface

The optional read-only SQL entry brings relational projection, filtering, aggregation, bounded joins, and multi-time-point statistics onto the same snapshot and permission boundary;
single `SELECT` statements, isolated execution, host hard limits, and native candidate pushdown let it serve analytical queries
without bypassing tenant isolation, bi-temporal semantics, or evidence re-checks.

### 7.6 Compact and Succinct Data Structures for Space and Access Efficiency

Bit-packed integer blocks, delta-coded position tables, quantization codes and bit-planes, CSR/CSC adjacency, compressed radix trees,
augmented ordered trees, and blocked Bloom filters cover storage pages, inverted indexes, vectors, graphs, and foundation indexes,
reducing resident memory and I/O amplification while preserving canonical semantics and verifiability.

### 7.7 A Verifiable Storage Kernel

WAL frame verification and frame chains, columnar MVCC, incremental runs, atomic Manifest publication, immutable index artifacts,
strong digests and integrity trees, bounded recovery-proof memory, streaming backup/recovery-pack coordination, encrypted replication, and Retention lifecycle
together deliver "verifiable durability" rather than best-effort writes.

### 7.8 Built-In Resource and I/O Governance

Not bolted-on rate limiters: parent-child memory ledgers, device-level I/O admission, deadline-indexed scheduling, RAII reservations, and
index-runtime peak contracts run through the engine, storage, WAL, and client response encoding, making larger-than-memory and continuous-write scenarios explicitly budgetable.

### 7.9 Ports & Adapters and Clear Module Boundaries

Workspace crates split by responsibility, ports-and-adapters dependency directions, immutable algorithm/quantization/partition registries,
default `unsafe_code = "forbid"` (with audited exceptions only), cross-architecture canonical byte constraints, and
replaceable storage/index/protocol adapters let evolution speed and architectural clarity coexist.

### 7.10 Multi-Form Access and a Complete Delivery Surface

Single-binary `cogniviumd`, non-root container images, Compose and systemd deployment, HTTP/JSON and gRPC streaming queries,
five-language SDKs, C ABI, MCP stdio, plus TLS/mTLS/OIDC/SPIFFE, policy, audit, metrics, and query tracing,
covering use cases from embedded libraries to standalone services.

### Comparison With Adjacent System Categories

| Category | Typical problem solved | How CogniviumDB differs |
|---|---|---|
| Vector database | Semantic similarity recall | Vectors are only derived representations; results are re-checked against Claim and Evidence |
| Graph database | Relationships, traversal, pattern matching | Adds evidence, bi-temporal semantics, memory, hybrid retrieval, and evolution on top of relationships |
| Full-text search engine | Terms, phrases, ranking | Full-text candidates share budgets and snapshots with graph, vector, time, and permissions |
| RDF / triple store | Open semantics and ontologies | A two-layer model balances interoperability with high-performance projections |
| Agent Memory product | Conversation and long-term memory | Provides transactions, provenance, conflict handling, versioning, queries, and database operations |
| Agent / Agent OS | Tasks, models, and workflow runtime | Owns only knowledge, memory, evidence, and queries; does not embed an orchestration runtime |

---

## 8. Typical Requests and Data Flows

1. **Ingestion and promotion**: `POST /v1/knowledge/external-observations` writes observations, which become
   Claims and Evidence through review/promotion; tenant, Artifact version binding, and evidence locators are validated before writing.
2. **Retrieval and GraphRAG**: queries or `POST /v1/retrieval/graph-rag` run multi-channel recall,
   RRF fusion, graph expansion, and evidence bundling on a fixed snapshot.
3. **Verification**: `POST /v1/knowledge/verify-answer` re-checks candidate answers against evidence constraints and returns structured conclusions.
4. **Restricted SQL analytics**: `POST /v1/query/sql` (with the `sql` feature enabled) runs read-only aggregation, bounded joins, and
   multi-time-point statistics over authorized snapshot tables and retrieval relations.
5. **Index operations**: `/v1/indexes/...` provides generation build, activation, rollback, and reclamation;
   `/v1/retention/...` manages the retention-projection lifecycle.
6. **Recovery and verification**: `cogniviumd verify / checkpoint / backup / verify-backup`, recovery packs, and read-only replicas.

---

## 9. Current Status and Boundaries

CogniviumDB is currently in **Production Preview, not GA, and not a production-certified
out-of-the-box system**. Delivered and specially verified areas should be read separately from open boundaries:

- **Complete / relatively mature**: Claim/Evidence/Observation ledger, bi-temporal reads, EvidenceBundle and answer verification,
  CDC/Outbox, core storage and recovery mechanisms, multi-channel retrieval and index generation lifecycle, authentication and TLS/mTLS/SPIFFE,
  encryption and Retention infrastructure, five-language SDKs / C ABI / MCP / gRPC, and basic optional read-only SQL capability.
- **Still Partial or gated**: physical HDD 30-sample certification, full native ARM64 matrix, 24h/7d/30d soak,
  real power-loss / ENOSPC / hardware-fault matrices, full parent-pool accounting of Engine State and remaining memory owners,
  full typed columnar projection and full JSON-LD/RDF coverage, full encrypted-replication and Retention lifecycles,
  independent security audit and supply-chain release certification; restricted object-policy SQL entry, audit evidence, and some typed/index pushdowns remain limited;
  succinct data structure optimizations (compact row-group directories, blocked EF, etc.) and RLBWT path-index directions are still in performance branches or proposal validation and have not entered default paths or persistent formats.
- **Explicit non-goals**: general SQL/Cypher/GQL compatibility, distributed sharding and consensus, automatic failover, multi-writer clusters;
  the current single process hosts static multi-database setups (up to 32 private catalogs), and replication/replica management is a managed, explicit operational flow.

This document therefore describes **the architecture design and its core
characteristics**; it does not mean every item has completed production
certification. Any performance, media, or reliability claim must rest on the
corresponding gate evidence. Defaults remain conservative: Raw pages, the exact
vector oracle, explicitly built and activated advanced persistent indexes, and the
learned sparse model disabled by default.

---

*This is an overview architecture article. Specific formats, constants, and gate conditions are governed by the corresponding design documents, dedicated verification documents, and source code.*
