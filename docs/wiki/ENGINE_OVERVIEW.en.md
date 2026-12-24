# CogniviumDB Engine Technical Guide

> [**简体中文**](ENGINE_OVERVIEW.md) · **English**
>
> Read alongside the [Architecture Overview](ARCHITECTURE_OVERVIEW.en.md). This document focuses on
> `src/engine.rs` and the `src/engine/` submodules, explaining the Engine's responsibilities in
> the overall architecture, code organization, startup and state management, read/write paths,
> index lifecycle, recovery operations, and resource/security mechanisms. The project is in
> **Production Preview**; some capabilities are still migrating or under validation — see Section 10.

---

## 1. Engine Positioning and Boundaries

In CogniviumDB's ports-and-adapters architecture, **the Engine is the sole composition root**
and the facade directly used by embedders (`Database` and the explicitly encrypted
`EncryptedDatabase`).

Its responsibilities can be summarized as:

- **Assembly and lifecycle**: create and own `StorageEngine` (`OnlineStorage` / `LocalStorage`),
  `Wal`, `LocalArtifactStore`, `ResourceGovernor`, `PageCodecRuntime`, index runtime,
  Retention runtime, replication runtime, and the optional learned-sparse runtime; validate
  config and policies, perform open/recovery/readiness, and release resources on shutdown.
- **Transaction coordination**: organize validation, idempotent replay, state mutation, storage
  `prepare`, WAL durability, storage `publish`, in-memory state publication, index and Retention
  sync, and co-committed audit/Outbox/execution receipts through a single commit lock and
  commit admission gate.
- **Domain semantics**: maintain Claim / Evidence / Observation lifecycle and contradictions,
  bi-temporal reads, Agent Memory (TTL, feedback, consolidation), Resource / Artifact and
  semantic layer (Context / Shape / Ontology / ProjectionSet), plus deletion ledger and
  object policy governance state.
- **Query coordination**: map requests to authoritative access under a fixed tenant/snapshot,
  select and execute physical plans, index candidates, temporal and relationship access,
  paging/streaming results, and re-check permission, status, time, and evidence before output;
  also expose the engine entry for restricted read-only SQL.
- **Derivatives and operations**: manage index generation build, activation, rollback,
  reclamation, and self-healing rebuilds; run checkpoint, verify, scrub, backup/restore,
  recovery pack, Retention, replication, encryption key-dependency audit, and storage
  re-encryption.

The Engine deliberately does **not** take on:

- HTTP/gRPC/MCP protocol parsing or transport authentication; those live in `src/api`,
  `transport-tls`, and related layers.
- Concrete index algorithms, vector quantization/distance kernels, or storage page formats;
  these are provided by `crates/index-*`, `crates/vector-*`, and `crates/storage-*`.
- Workflow orchestration or agent reasoning; it only maintains knowledge, memory, evidence,
  and queryable state.
- Treating derived indexes as truth: indexes only produce candidates, while final visibility
  and evidence re-checks always return to authoritative state.

---

## 2. Code Structure and Module Map

`src/engine.rs` defines the core `Database`, `DatabaseConfig`, open entry points `open` /
`open_with_runtime` / `open_encrypted`, and a large set of cross-module coordination methods
and internal types. Features are split into `src/engine/` submodules by responsibility to keep
files focused.

```mermaid
flowchart TB
  subgraph ENTRY["Entry & Assembly"]
    DB["engine.rs: Database / DatabaseConfig / open"]
    INIT["initialization: locks / root directory / format & metadata publication"]
    VERIFY["verification: config & policy checks / verify / scrub report"]
    ENC["encrypted_database: EncryptedDatabase / encrypted registry"]
  end

  subgraph WRITE["Writes & Domains"]
    KNOW["knowledge: ingest / promote / idempotency / replay"]
    RES["resources: Resource / Artifact / point / range / write capability"]
    SEM["semantic: Context / Shape / Ontology / ProjectionSet / export"]
    MEM["memory / memory_ttl / memory_feedback / memory_consolidation"]
    GOV["contradiction / claim_lifecycle / claim_batch_transition / hook_rules / object_policy"]
  end

  subgraph READ["Reads & Queries"]
    QUERY["query: planning / access / scalar_access / temporal / relationship / secured"]
    PAGE["query::page / query_wire / query_batch / query_audit / query_observation"]
    STATS["statistics / authority_scan / ordered_identity / result_memory"]
    RETR["retrieval / hybrid_claims / indexed_candidates / frozen_claim_index"]
  end

  subgraph INDEX["Indexes & Derivatives"]
    IDX["indexes: registry / build / activate / rollback / reclaim / maintenance"]
    IDXSUB["indexes::sync / external_source / rebuild_state / learned_sparse / graph_analytics"]
    RUNTIME["index_memory / artifact_store / artifact_debt / artifact_purge / artifact_reclamation"]
  end

  subgraph PERSIST["Persistence & Operations"]
    STATE["state: Knowledge / Resource / Semantic / Delivery / Catalog"]
    AUTH["authority: Repository / ReadSnapshot / durable points / migration / coverage"]
    PERS["persistence / recovery / backup / recovery_pack / checkpoint"]
    ASYNC["retention_runtime / retention_control / replication / encrypted_* / deletion_ledger"]
  end

  DB --> INIT
  DB --> VERIFY
  DB --> ENC
  DB --> WRITE
  DB --> READ
  DB --> INDEX
  DB --> PERSIST
  KNOW --> STATE
  RES --> STATE
  SEM --> STATE
  QUERY --> STATE
  QUERY --> IDX
  QUERY --> STATS
  WRITE --> AUTH
  PERS --> AUTH
  INDEX --> RUNTIME
  INDEX --> IDXSUB
```

Main submodule responsibilities:

| Module | Main responsibilities |
|---|---|
| `knowledge`, `knowledge_batch` | Observation ingestion and promotion, idempotency records and replay, batch knowledge transactions, evidence/Claim construction and gates |
| `resources`, `resource_points`, `resource_catalog_memory` | Resource / Artifact point reads and search, identity ranges, write capability and catalog memory governance |
| `semantic`, `semantic_page`, `semantic_projection_build`, `ontology_*`, `shape_set_*`, `projection_set_*` | Semantic documents, Context, Shape/Ontology, ProjectionSet registration/activation, export and paging |
| `memory`, `memory_ttl`, `memory_feedback`, `memory_consolidation`, `memory_authority` | Agent Memory CRUD/search, TTL reaping, feedback adjudication, consolidation pipeline and authoritative reads |
| `contradiction`, `claim_lifecycle`, `claim_batch_transition`, `claim_fields` | Contradiction relations and resolutions, Claim state transitions, batch transitions, field projection maintenance |
| `query` and subdirectories | Query planning, access paths, temporal/scalar/relationship reads, paging, streaming, result memory, secured queries |
| `indexes` and subdirectories | Index registry and built-in provider assembly, generation build/activate/rollback/reclaim, incremental sync, self-healing, external build sources and learned sparse |
| `authority` | WAL-derived logical objects, `AuthorityRepository` / `AuthorityReadSnapshot`, durable point reads, coverage proofs and history migration |
| `persistence`, `recovery`, `recovery_pack`, `backup` | Record batch construction and publication, WAL/recovery-pack coordination, recovery proof memory, checkpoint, backup and install |
| `operations`, `verification`, metrics-related | Query helper APIs, `verify`, `checkpoint`, `checkpoint_range`, runtime metrics and health snapshots |
| `admission`, interaction with `resource_governor` | Commit admission and contention statistics, resource budgets and I/O context injection |
| `hook_rules`, `hook_trust`, `object_policy`, `object_labels` | Database Hook rules and trust roots, object-level policy and labels, control-query binding |
| `retention_runtime`, `retention_control`, `retention_projection`, `retention_catalog` | Retention runtime, build/catch-up/activate/rollback/reclaim and authoritative projections |
| `replication`, `encrypted_replication` | Read-only/managed replicas, source status, package export, mirror install and retention policy |
| `encrypted_database`, `encrypted_index_commit`, `encrypted_memory`, `encrypted_resource_write`, `encrypted_semantic` | Public operation surface of the explicitly encrypted database, encrypted commit receipts and index/memory/resource/semantic writes |
| `deletion_ledger`, `artifact_debt`, `artifact_purge`, `artifact_reclamation`, `index_reencryption`, `storage_reencryption` | Deletion obligations and sweeps, artifact debt/purge/reclamation, index and storage re-encryption |
| `statistics`, `wire_json`, `query_wire` | Statistics catalog, structured JSON assembly and query response wire encoding |

---

## 3. Configuration, Startup, and Readiness

`Database::open(config)` delegates to `open_with_runtime(config, runtime)`, which accepts an
injectable `DatabaseRuntime` (device identity resolution and I/O target directory).
`open_encrypted` returns an independent `EncryptedDatabase` owner boundary without widening the
plaintext `Database` operation surface.

The main startup and readiness flow is:

```mermaid
flowchart TB
  A["Database::open / open_with_runtime"] --> B["validate config, open policies, Hook trust snapshot"]
  B --> C["resolve device identity, build ResourceGovernor and directory I/O targets"]
  C --> D["acquire database lock and root directory lease (exclusive write / read-only replica)"]
  D --> E["open WAL / Storage / Manifest, verify recovery chain and coverage proofs"]
  E --> F["rebuild State (WAL tail + checkpoint + recovery pack)"]
  F --> G["run projection migration on demand (external-sort, epoch-2 coverage)"]
  G --> H["assemble index registry and persistent generations; fall back to exact paths and queue rebuilds on absence/failure"]
  H --> I["open Retention / Replication / encryption and optional learned-sparse runtime"]
  I --> J["readiness decision: readiness flag and metrics available"]
```

Key points:

- **Config and policy validation first**: `verification::validate_config` and open-policy checks
  run before directory side effects; an encrypted config in a pending open state is rejected.
- **Access mode**: `DatabaseAccessMode` distinguishes writable owner from read-only replica
  opens; read-only mode requires an existing replica directory, and write entry points return a
  read-only conflict consistently.
- **Locks and root lease**: `initialization` manages the exclusive file lock, root directory
  lease, and root FORMAT metadata publication so a data directory is never opened by multiple
  writers concurrently.
- **Recovery and proofs**: recovery validates the WAL manifest/segment chain, checkpoint, and
  recovery-pack anchors; recovery proof memory is governed by the parent ledger, while business
  `State` and decoded objects remain a separate ownership domain.
- **Index startup**: persistent generations are opened and verified through the artifact store;
  on absence, corruption, or unreadiness, provider capabilities trigger exact/authoritative
  fallback and a rebuild queue entry instead of treating derivative failure as fact corruption.
- **Readiness flag**: derived failures such as index or Retention sync errors can set readiness
  false, causing new writes and controlled read entry points to reject or degrade accordingly.

---

## 4. State Organization and Disk Authority

### 4.1 Engine State Split by Domain

`Database` holds `RwLock<State>`. `state/` splits it by consistency and lifecycle into separate
data-ownership modules:

- `knowledge`: Claim, Observation, Evidence, idempotency and historical context;
- `resource`: Resource / Artifact / Memory current views and directories;
- `semantic`: semantic Context / Shape / Ontology / ProjectionSet and projection rows;
- `delivery`: Outbox, audit, execution receipts and similar delivery state;
- `catalog`: index catalog, Retention catalog, Hook and statistics directories;
- plus bounded directories such as `evidence_directory`, `observation_directory`, and `history_memory`.

Commit paths apply state under the `RwLock` write lock; queries read under a fixed
`commit_seq` / `snapshot_seq` and never observe half-committed state. Snapshot reads do not
block writers for long.

### 4.2 Authority Ports and Disk Authority

`authority/` defines the Engine's object-safe view of durable authority:

- `AuthorityRepository` and `AuthorityReadSnapshot` expose narrow interfaces with tenant,
  snapshot, range, row/byte budget, and deadline; they never leak file, page, container, or
  codec layouts to callers.
- Point reads, batch reads, history scans, and typed reads are served by the local adapter on
  a pinned snapshot capability, checking physical commit numbers, types, schemas, closures, and
  payload identity row by row; a lagging or corrupt store must not fall back to in-memory guessing.
- Before a new knowledge write is WAL-durable, predecessors are validated against an
  authoritative snapshot consistent with the storage head, and `DurableRecord`, Observation,
  Evidence/Claim, and closures are published in the same storage prepare batch.
- Coverage proofs use fixed binary rows isolated by head, binding domain digests and incremental
  chains; recovery recomputes and compares them independently, failing closed on mismatch rather
  than silently ignoring it.
- History migration during startup uses governed external-sort and temporary workspaces:
  the event phase rebuilds identity history, the physical phase augments history by physical
  key, and coverage plus objects are published together.

The compatibility in-memory views in `state/` still serve part of queries and recovery;
Authority ports now cover online atomic projection and point/history reads for domains such as
Resource/Claim, while other domains (Memory, semantic documents, audit, Outbox, some control
catalogs) are still migrating. This boundary is a key prerequisite for larger-than-memory
production deployment — see Section 10.

---

## 5. Write Path and Single Committer

All mutating operations (knowledge ingest/promotion, Resource writes, Memory, semantic
registration, index lifecycle, contradiction/governance, batch migration, Retention control,
etc.) follow a unified single-committer model:

```mermaid
sequenceDiagram
  participant C as Caller (API / embedded / SQL admin)
  participant E as Engine
  participant A as Authority ReadSnapshot
  participant S as StorageEngine
  participant W as WAL
  participant I as IndexSync / RetentionSync
  participant M as State (RwLock)

  C->>E: request (authenticated tenant context)
  E->>E: validate input, policy, idempotency key (tenant, key)
  E->>E: acquire commit lock and commit admission (CommitActivity)
  E->>A: capture snapshot consistent with storage head to validate predecessors
  E->>S: prepare(MutationBatch) reserves deltas and ownership
  E->>W: append transaction frame and sync
  W-->>E: durable receipt / commit_seq
  E->>S: publish(PreparedWrite, receipt)
  E->>M: take write lock, apply_record publishes state and idempotent result
  E->>I: sync derived indexes and Retention; failures trigger exact fallback/rebuild queue
  E-->>C: result (success or structured failure)
```

Key mechanisms:

- **Commit admission**: `admission` provides bounded-wait, deadline-aware commit lock entry
  and independent statistics (`CommitActivity` / `CommitWait`), tracking waits, wait time,
  longest wait, timeouts, and rejections separately for bounded writes, blocking commits, and
  consistent-read fences; the uncontended path never reads a clock, and maintenance/control
  entry points can use non-queueing try-lock with retryable backpressure errors.
- **Idempotency and replay**: idempotency keys are scoped to `(tenant, key)`; inside the commit
  lock, replay is checked first and returns the original response without a new commit.
  Replay checks and state application share the same durable record semantics.
- **Pre-allocation and ownership**: candidate mutations and resource reservations (memory,
  storage deltas) complete before WAL durability and bind to `PreparedWrite`;
  `prepare_storage_record` builds the durable record and storage mutations, `append_wal_record`
  makes them durable, and `publish_prepared_record` consumes the same capability, avoiding
  double admission and state inconsistency.
- **In-memory publication**: `apply_record` updates domain state, idempotent entries, Outbox,
  audit, and receipts under the write lock; paths such as `knowledge::ingest` read back the
  durable response after publication and treat its absence as corruption.
- **Derivative sync**: `synchronize_indexes_after_commit` projects the same commit into Claim /
  Resource / Memory index deltas and applies them independently per generation; a single
  provider failure affects only its own health and exact fallback, not other indexes. Retention
  sync runs after the state lock is released and closes the readiness flag on failure.
- **Decisions and rejection**: requests failing field/confidence/evidence-locator/vector/
  policy/Hook gates return rejected or review responses and never enter the verified view;
  failures never leave partially visible state.
- **Explicit encryption path**: `EncryptedDatabase` provides independent encrypted commit
  receipts and ownership chains for resource writes, knowledge commits, indexes, memory, and
  semantic operations; the plaintext `Database` does not expose these widened operations.

---

## 6. Read Path and Query Coordination

`Database::query` / `query_with_receipt` is the native query entry, `retrieve` produces
evidence bundles, and `verify_answer` performs evidence-constrained verification of answers.
With the `sql` feature enabled, `query_sql` is also available. Results can be wrapped in
`QueryFailure` with failure receipts, and produce `PlanTrace` output that never leaks filtered
content.

```mermaid
flowchart LR
  Q["Request: tenant / snapshot / valid_time / deadline / budget"] --> VAL["Request validation and query observation"]
  VAL --> PLAN["planning: bind fields/params/labels -> stats and cost planning"]
  PLAN --> ACCESS["Access path selection"]
  ACCESS --> IDX["Index candidates (exact/range/prefix/temporal/relationship seek)"]
  ACCESS --> SCAN["Authoritative scans and known paths"]
  ACCESS --> SEC["Secured queries / object policy context"]
  IDX --> CHECK["Authority re-check: tenant / status / bi-temporal / deletion / TTL / evidence / all predicates"]
  SCAN --> CHECK
  SEC --> CHECK
  CHECK --> EXEC["Execution / aggregation / relationship expansion / paging"]
  EXEC --> WIRE["result_memory accounting + wire_json / query_wire encoding"]
  WIRE --> OUT["QueryResponse / Page / streaming batches / SQL Response"]
```

Module responsibilities and design points:

- **Planning and access paths**: `query/planning.rs` prepares a bound query and physical plan;
  `access.rs`, `scalar_access.rs`, `temporal.rs`, `relationship_access.rs`, `evidence.rs`,
  `ordered_identity.rs`, and `authority_scan.rs` handle scalar/range/prefix/temporal,
  relationship endpoint seek, evidence association, and ordered identity directories.
- **Fixed snapshots and authority re-check**: every candidate must be re-verified against
  authoritative state at the fixed `snapshot_seq` for tenant, Claim status, valid/system time,
  tombstones, deletion proofs, TTL, and all predicates; an index candidate or an authorized
  side is never proof of authorization for the other side. Stale watermarks, corruption, or
  over-budget index branches fall back to authoritative scans as a whole and never return
  partially unchecked results.
- **Budgets, deadlines, and degradation**: every operator, scan, join build, page, and wire
  encoding shares the absolute deadline and scan/join/result-memory budgets; budget exhaustion
  returns explicit errors or reasoned degradation, never presenting the first pages as full results.
- **Determinism and explanation**: stable ordering, deterministic tie-breaks, and plan/policy/
  generation digests enter the execution trace; `EXPLAIN` accesses no data, while
  `EXPLAIN ANALYZE` returns sanitized actual operator statistics and watermarks.
- **Paging and streaming**: `query::page` and its `streaming` submodule support materialized and
  streaming page sessions, directory roots and cursor state, and streaming batches for
  HTTP/gRPC; `query_batch` provides batch query entry.
- **Security context**: `query::secured` executes restricted queries under object policy
  control, validating identity, policy generation, and delivery per object; object-policy mode
  limits some cross-domain relationships and SQL binding capabilities.
- **Restricted read-only SQL**: with the `sql` feature enabled, the Engine uses
  `cognivium-sql-datafusion` to execute single read-only `SELECT` statements over authorized
  Arrow snapshot tables, graph edges, and retrieval results, constrained by host per-statement
  input/memory/output/row/join/timeout limits while retaining predicate, tenant, bi-temporal,
  and policy re-checks. Default builds do not load the SQL engine.
- **Retrieval and answer verification**: `retrieval` / `hybrid_claims` / `indexed_candidates`
  coordinate text, vector, sparse, and graph-proximity candidates, fuse them under a unified
  budget, and return structured evidence bundles; `operations::verify_answer` checks missing
  evidence, conflicts, and degradation.

---

## 7. Index Lifecycle, Derivative Sync, and Self-Healing

The Engine owns `index_registry`, a set of active `MutableIndex` handles, and optional
paged full-text/vector, learned-sparse, graph-analytics, and structured Hybrid handles.

- **Registration and built-in providers**: on startup, providers are assembled per config for
  BM25/paged BM25, exact/ANN/paged-quantized vectors, learned sparse, graph/analytics, and
  scalar/temporal indexes. The registry dispatches capabilities and identity only; concrete
  layouts, quantization, and distance kernels remain in independent crates.
- **Generation state machine**: `index-catalog` records building / ready / active / retired /
  failed. Engine methods `build_index_generation`, `activate_index_generation`,
  `rollback_index_generation`, `reclaim_index_generations`, `index_generations`,
  `index_health`, and `run_index_maintenance` handle durable builds, CAS activation, rollback,
  reclamation, and health views. Activation requires reopen, strong digest/semantic verification,
  scrub, and recall gates; failed generations remain invisible.
- **Incremental and external builds**: `indexes::sync` projects commits into per-index deltas
  and applies them generation by generation; `external_source` / `authority_external_source`
  support larger-than-memory external build sources, governed workspaces, and multi-pass merge.
  Build and open memory peaks are admitted by `index-runtime` and `IndexMemoryRuntime`.
- **Self-healing and degradation**: if an index cannot apply a delta after a successful commit
  (overlay limit, dimension change, structural error), the Engine switches that channel to
  exact fallback (`degraded_exact`), records structured health, and queues a shadow rebuild.
  At most one pending rebuild exists per logical index; later failures only advance the trigger
  watermark. Only failure of the authoritative commit or exact fallback itself makes the database
  not-ready; derivative failure never rolls back a successful commit.
- **Artifact lifecycle**: `artifact_store` manages immutable generation staging, manifest
  publication, and verification; `artifact_debt` / `artifact_purge` / `artifact_reclamation` and
  `deletion_ledger` coordinate debt tracking for unreferenced artifacts, delayed reclamation,
  and deletion obligations; `index_reencryption` handles encrypted index re-encryption commits.
- **Statistics coordination**: the `statistics` catalog and `query/planning` share watermarks
  and commit sequence; statistics only affect cost estimation and never replace authoritative
  filtering; stale or inconsistent watermarks fall back to safe scans.

---

## 8. Recovery, Backup, and Persistence Operations

- **Checkpoint and verify**: `operations::checkpoint` / `checkpoint_range` coordinate storage
  and WAL anchors and trigger online merge or range checkpoints; `operations::verify` returns
  `VerificationReport` and index scrub verification covering WAL, recovery records, storage, and
  active index artifacts.
- **Recovery and recovery packs**: `recovery` verifies WAL chains, checkpoints, and
  recovery-pack anchors, manages recovery proof memory and incremental record access;
  `recovery_pack` and `recovery-pack-local` cooperate on streaming two-pass coordination,
  capacity ledger, and temp namespace cleanup. Failed recovery leaves no partially visible state.
- **Backup and install**: `backup::backup` produces a `BackupManifest` via snapshot coordination,
  with file publication handled by `backup-local`; `install_backup` supports mode-specific
  installation, and `verification` provides read-only verify-backup checks.
- **Retention**: `retention_runtime`, `retention_control`, `retention_projection`, and
  `retention_catalog` manage retention generation registration, build, catch-up, activation,
  rollback, scrub, and reclamation; the runtime holds only verified handles and reconstruction
  deltas, while durable lifecycle truth stays in the catalog.
- **Replication and read-only replicas**: `replication` works with `replication-local` /
  `replication-http` / `replication-mirror` / `encrypted_replication` for source enabling,
  package export and paged reads, replica registration/acknowledgement, managed replica
  install/refresh/repair/scrub, and retention status queries; `DatabaseAccessMode` supports
  opening a data directory as a read-only replica.
- **Explicit encrypted database**: `EncryptedDatabase` encapsulates KMS envelope encryption,
  encrypted storage/index/semantic/memory/replication and backup install; `encryption_profile`,
  `storage_reencryption`, `index_reencryption`, and `key_dependency_audit` provide historical
  key-dependency audit, storage/index re-encryption, and cross-owner read-only key-dependency
  snapshots; `encrypted_database_registry` manages static multi-database registration and
  resource declarations.
- **Deletion and reclamation**: `deletion_ledger` records deletion obligations, holds/releases,
  selects due items in order, and runs sweeps; `artifact_*` reclaims physical artifacts; these
  operations are constrained by commit admission and the device capacity ledger.
- **Read-only and maintenance modes**: `operation_readonly`, `read_only_tests`, and access-mode
  gates ensure read-only replicas do not perform writes, re-encryption, or destructive
  maintenance; background maintenance runs under schedulers and budgets through unified entries
  such as `run_index_maintenance` and `run_background_maintenance` (encrypted DB).

---

## 9. Resource Governance, Security, and Observability

- **Memory and I/O governance**: `Database` holds a process-level `ResourceGovernor`,
  `PageCodecRuntime`, and device I/O context injected by `DatabaseRuntime`; query result memory
  (`query_result_memory`), wire memory (`query_wire_memory`), index memory runtime, paged
  vector/full-text query memory, Retention read memory, and consolidation memory derive child
  pools from the parent and charge RAII reservations after admission.
- **Page codec and device scheduling**: columnar page codec sessions share governed sessions
  with recovery packs, external sort, and storage publication; all persistent reads/writes
  carry workload/class and absolute deadlines and pass through the device I/O scheduler.
- **Commit security boundary**: authentication, tenant, and roles are established by the API
  layer and passed in; the Engine still enforces tenant isolation, object policy, Hook rules,
  database lock, and readiness. Object-level policy is enforced during queries and writes via
  `object_policy` / `ActiveObjectSecurityLease`.
- **Hooks and approval**: `hook_rules` / `hook_trust` maintain the Hook catalog, rule IR, and
  trust snapshots, validating writes and issuing commit receipts; Hook public-key configuration
  is fixed at open time without hot reload, and administrative changes carry capacity and
  generation constraints.
- **Audit and observability**: `query_audit`, `query_observation`, `delivery_log`,
  `outbox_page`, and `metrics` expose query audit intent, redacted observations, delivery logs,
  Outbox paging, and low-cardinality metrics; `write_activity` / `metrics` expose commit
  activity, recovery stats, index health, and resource snapshots.
- **Error model**: unified stable error codes and structured errors (e.g. `Backpressure`,
  `RecoveryRequired`, `Conflict`, `DeadlineExceeded`, read-only conflicts) distinguish
  retryable, recovery-required, concurrency-conflict, and input errors without leaking sensitive
  object content.

---

## 10. Test Support and Current Boundaries

The Engine provides reusable test and fault-injection facilities:

- `commit_test_hooks` and controllers under `#[cfg(feature = "fault-injection")]` such as
  `hook_commit_faults` and `hook_trust_faults` inject errors, panics, or independent process
  exits at storage-prepared, WAL publication, Hook commit, and key-dependency audit boundaries
  for recovery and idempotency verification.
- `test_*` helper modules and `tests` subdirectories cover clocks, temp directories, native
  admission/phase/wait, and fault-injection probes, with extensive assertions on commit
  sequences, resource conservation, recovery consistency, and specific error semantics.

Boundaries still open or migrating (consistent with the overall Production Preview status):

- **Disk authority migration**: `state/` still keeps compatibility in-memory views; domains
  such as Resource/Claim have adopted `AuthorityRepository` / authoritative projection and
  history migration, but Memory, semantic documents/derived rows, audit, Outbox, control
  catalogs, and some query re-checks/TTL/index builds/verify still need to move off full-history
  Engine collections to support fully larger-than-memory deployment.
- **Memory admission and persistence coverage**: some temporary conversion arrays, compiled
  generation residency, and allocator/RSS are not yet fully inside the parent ledger; pre-decode
  peak plans for record codecs are still being completed.
- **Recovery and performance gates**: physical HDD 30-sample performance/tail-latency
  certification, full native ARM64 matrix, soak tests and real power-loss/ENOSPC/hardware-fault
  matrices, full encrypted-replication/Retention lifecycle, and independent security audit
  remain open; much current functional verification uses persistent virtual disks and does not
  equal production media certification.
- **Capability status**: read-only SQL is an optional feature with limitations on object-policy
  and audit entry points; succinct data structure optimizations and some performance branches
  remain under validation and do not change default persistent formats or semantics; distributed
  sharding, consensus, and automatic failover are outside the current Engine scope.

---

*This document focuses on the Engine's responsibilities and implementation mechanisms; specific
configuration items, error codes, and gate status are governed by source code, related design and
verification documents, and `docs/wiki/ARCHITECTURE_OVERVIEW.en.md`.*
