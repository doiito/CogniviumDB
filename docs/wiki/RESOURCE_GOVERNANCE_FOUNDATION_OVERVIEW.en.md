# CogniviumDB Resource Governance and Foundation Layer

> **English** · [**简体中文**](RESOURCE_GOVERNANCE_FOUNDATION_OVERVIEW.md)
>
> Read alongside the [Architecture Overview](ARCHITECTURE_OVERVIEW.en.md),
> [Engine](ENGINE_OVERVIEW.en.md), [Retrieval Layer](RETRIEVAL_LAYER_OVERVIEW.en.md),
> [Semantic Governance Layer](SEMANTIC_GOVERNANCE_OVERVIEW.en.md), and
> [Storage Kernel Layer](STORAGE_KERNEL_OVERVIEW.en.md) documents. This document covers the
> cross-cutting resource governance and foundation layer: the resource governor
> (`crates/resource-governor`), shared contracts (`crates/common`), domain types and scalars
> (`crates/types`, `crates/scalar`), intervals and statistics (`crates/interval`,
> `crates/ordered-statistics`, `crates/integer-codec`), graph and membership primitives
> (`crates/graph-topology`, `crates/membership`), persistent and authenticated maps
> (`crates/persistent-map`, `crates/authenticated-map`), external sorting and integrity
> (`crates/external-sort`, `crates/integrity-tree`, `crates/page-codec`), and host-boundary
> utilities (`crates/file-lock`, `crates/private-file`, `crates/strict-json`,
> `crates/process-allocator`, and others). The overall project is in **Production Preview**.
> These foundational components give upper layers contracts, ledgers, and algorithm kernels, but
> passing local component verification does not add up to whole-product production
> certification; current state and open gates appear in Section 10.

---

## 1. Positioning and Boundaries of Resource Governance and the Foundation Layer

### 1.1 Position in the Architecture

CogniviumDB uses a port–adapter structure with a single composition root. The resource
governance and foundation layer sits below all business layers and beside the storage and
retrieval kernels, providing three kinds of cross-cutting capability:

- **Resource governance**: turns retained memory, device I/O, and device capacity into
  admissions, accounting, and permits that can be revoked along the call path, rather than
  leaving them as configuration fields.
- **Shared contracts**: unifies stable errors, monotonic deadlines, digests, budgets,
  publication fences, range watermarks, read observers, streaming integrity utilities, and
  exclusive gates so components do not invent their own error codes or lifecycle rules.
- **Algorithm and format kernels**: supplies typed identifiers, exact scalar ordering, interval
  indexes, weighted order statistics, graph topology, membership filters, persistent and
  authenticated maps, external sorting, integrity trees, and page/integer codecs as
  independently testable infrastructure.

This layer does not understand tenant policy, Claim semantics, retrieval ranking, or business
recovery flows. It receives caller-supplied limits, deadlines, budgets, identities, and data
shapes, and returns admission results, permit objects, stable errors, canonical formats, or
digest-bearing materialized results.

### 1.2 Main Responsibilities

- **Parent–child retained-memory ledger**: `SharedMemoryBudget` maintains the retained-memory
  ledger for process roots and child pools; every reservation is an RAII token charged on
  allocation and released along the ancestor chain on drop. `SharedResourceBudget` combines
  candidate allowance, I/O bytes, and deadline into a shareable, tighten-only work budget with
  a contract fence.
- **Device I/O admission**: `DeviceIoGovernor` tracks per-device in-flight operations,
  in-flight bytes, per-request bounds, a bounded wait queue, and per-class weights. The
  scheduler layers deadline promotion and a slack window on per-class workload FIFO, and
  propagates deadlines through RAII permits, operation scopes, and streaming wrappers.
- **Capacity and durability support**: single-sample filesystem capacity observation,
  emergency reserves and capacity reservations, ledger-bound concurrent file synchronization
  through `DurabilityBarrier`, sticky `RecoveryFence` publication fencing, and directory
  batching and cleanup modules.
- **Shared error and time semantics**: `StableError` provides a stable `code`, `message`, and
  `retryable` triple; `Deadline` holds a monotonic absolute endpoint; `stable_io_error`
  preserves component errors and marks only transient OS I/O errors retryable.
- **Data and structure primitives**: exact decimal `OrderedNumber` / `OrderedScalar`, half-open
  `IntervalIndex`, prefix-summing `WeightedIndex`, CSR/CSC topology, versioned membership
  filters, budgeted persistent AVL maps, and authenticated KV maps.
- **Bounded materialization and verification**: governed external sorting, chunked Merkle
  integrity trees, versioned page and integer column codecs, strict JSON parsing, private file
  reads, governed directory batching, and process-allocator build identification.

### 1.3 Explicit Boundaries

- **Not allocator RSS or cgroup memory certification**: `SharedMemoryBudget` accounts for
  retained allocation charges declared by callers; it does not observe malloc metadata,
  allocator fragmentation, thread stacks, kernel page cache, or cgroup usage. It cannot
  replace process-level memory limits or cgroup verification.
- **Not a device SLA or hardware certification**: the I/O scheduler, deadline promotion, and
  capacity reservation provide protocol and software boundaries. Existing ablations and virtual
  disk records cannot replace real rotational HDD, cold-cache, queue-depth 1/2/4, controller
  write-back, or native ARM64 evidence.
- **Not a capacity quota or space reservation**: `filesystem_capacity` is one `statvfs`
  observation. `DeviceCapacityGovernor` admits only from the latest sample and active
  reservations; it does not guarantee that other writers, bursts between samples, or
  uninterruptible kernel I/O cannot exhaust the disk.
- **Not a credential or authorization system**: `private-file` verifies private regular-file
  identity and bounded reads, and `file-lock` owns OS file locks, but authorization,
  authentication, tenant isolation, and policy decisions remain with the upper security layer.
- **Not business authority or a security audit**: `membership` permits false positives and
  forbids false negatives, and is never authoritative storage. `authenticated-map` only
  authenticates immutable values under a caller-supplied trusted root; it does not establish
  which root is current and does not authenticate users. Strict JSON and private-file checks do
  not replace a complete security audit.
- **Not a default high-performance promise**: integer SIMD backends, compression codecs, I/O
  fast paths, and external-sort compression are constrained by explicit gates; candidates
  without native acceptance are not enabled by default.

### 1.4 Design Orientation

- **Budgets follow the path**: memory, I/O, candidates, bytes, deadlines, and operation counts
  enter real admission paths; reservation failure returns stable error codes instead of
  silently degrading or raising limits.
- **RAII and fail closed**: reservations release on drop, incomplete publication or I/O
  attempts permanently fence recovery on drop, and unknown algorithms, unknown codecs, invalid
  boundaries, and non-canonical fields are rejected.
- **Cumulative, not renewable**: deadlines use monotonic `Instant` and can only tighten to an
  earlier endpoint. Cloning a shared work budget shares one account, and callbacks may not
  increase remaining allowance or extend the deadline.
- **Portable formats and explicit versions**: CRC uses the IEEE format with a portable
  authority; codecs, codec registries, integrity algorithms, membership filters, and
  authenticated map nodes carry versioned keys, reserved built-in ID ranges, and canonical
  encodings.
- **Observation separated from accounting**: counters and snapshots describe admission,
  failure, pressure, and memory peaks, but a snapshot is not a lock. The "charged" basis for
  memory and I/O is stated separately from allocator, RSS, and physical-device bases.

---

## 2. Code Structure and Module Map

### 2.1 Crate Layering

The foundation layer consists of single-purpose, independently testable crates, with Engine and
the upper layers acting as composition roots.

| Module | Path | Main responsibilities |
|---|---|---|
| Resource governor | `crates/resource-governor` | `ResourceGovernor`, `DeviceIoGovernor`, `IoContext`, capacity admission, durability barrier, streaming I/O, and directory governance |
| Shared contracts | `crates/common` | `StableError`, `Deadline`, `Digest`, `SharedMemoryBudget`, `ResourceBudget`, publication fences, observers, stream and positioned I/O utilities, bounded caches |
| Domain types | `crates/types` | `TenantId` / `ResourceId` / `IndexId` / `ProviderId` string identifiers and length validation |
| Exact scalars | `crates/scalar` | Arbitrary-precision decimal `OrderedNumber`, `OrderedScalar`, prefix upper-bound computation |
| Intervals and order statistics | `crates/interval`, `crates/ordered-statistics` | Half-open interval AVL index; weighted prefix sums and prepare/commit updates keyed by value |
| Integer codecs | `crates/integer-codec` | Versioned integer column format, FOR bitpack built-in codec, portable/hardware kernel policy |
| Graph topology | `crates/graph-topology` | CSR/CSC canonicalized by edge ID, u64 and compact u32 offsets, adjacency construction and consistency verification |
| Membership | `crates/membership` | Versioned document envelope, full-key fingerprints, `BlockedBloom12`, and algorithm registry |
| Persistent map | `crates/persistent-map` | Immutable AVL map charged to a parent–child memory ledger; root clones share nodes |
| Authenticated map | `crates/authenticated-map` | BLAKE3 authenticated KV tree, proofs, batch reads, prepare-style updates, and bounded node-source SPI |
| External sort | `crates/external-sort` | Plans and admission, run format, multiway merge, scratch namespace, and optional encrypted protection |
| Integrity tree | `crates/integrity-tree` | Versioned chunked Merkle tree, resident/paged reads, external build, range proofs, and difference reports |
| Page codecs | `crates/page-codec` | Versioned page codec registry, session memory bounds, runtime, codec pools, and compression probes |
| File lock | `crates/file-lock` | `OwnedFileLock` owning an OS file lock and releasing it on drop |
| Private file | `crates/private-file` | Stable private regular-file identity verification, bounded reads, and atomic configuration replacement |
| Strict JSON | `crates/strict-json` | Parsing that rejects duplicate keys, out-of-bounds depth/nodes/bytes, and trailing content |
| Process allocator | `crates/process-allocator` | Build identity, exact standalone argument, and optional musl mimalloc wrapper |

### 2.2 Dependency Direction and Shared Contracts

The resource governance and foundation layer has no cyclic dependencies internally. `common`
provides the lowest-level error, time, budget, digest, and I/O observation types; algorithm
crates depend on stable errors and digests from `common`; `resource-governor` depends on
`common` and is reused by external sorting, integrity trees, and the storage kernel on some
infrastructure paths; `page-codec` and `resource-governor` jointly carry session memory and
I/O governance for storage and sort paths.

```mermaid
flowchart TB
  subgraph GOV["Resource Governance"]
    RG["resource-governor<br/>ResourceGovernor / DeviceIoGovernor<br/>capacity / durability / streaming I/O / directories"]
    PC["page-codec<br/>PageCodecRegistry / PageCodecRuntime<br/>codec pools / compression probes"]
  end
  subgraph CONTRACT["Shared Contracts common"]
    ERR["StableError / Result / Deadline / Digest"]
    MEM["SharedMemoryBudget / MemoryReservation<br/>SharedResourceBudget / Retained"]
    FENCE["RecoveryFence / KeyRange / RangeWatermarks<br/>ReadOperationObserver / BoundedCache"]
    IO["positioned_io / stream_io / io_errors<br/>catalog_scan / checksum / ordinal_proof"]
  end
  subgraph DATA["Data and Algorithm Primitives"]
    TY["types / scalar"]
    STAT["interval / ordered-statistics"]
    GRAPH["graph-topology / membership"]
    MAP["persistent-map / authenticated-map"]
    SORT["external-sort / integrity-tree / integer-codec"]
  end
  subgraph HOST["Host and Process Boundary"]
    EDGE["file-lock / private-file / strict-json<br/>process-allocator / exclusive gate"]
  end
  CONTRACT --> GOV
  CONTRACT --> DATA
  CONTRACT --> HOST
  GOV --> SORT
  GOV --> HOST
  TY --> DATA
  DATA --> UP["Engine / Storage Kernel / Retrieval and Semantic Layers"]
  SORT --> UP
  HOST --> UP
```

### 2.3 Engine Integration Points

- **Composition-root injection**: `src/engine.rs` holds the `ResourceGovernor` configuration
  and instance. Opening a database validates configuration and binds the parent memory
  account; `with_device_io_and_parent_memory` attaches the database retained-memory child
  budget to a caller parent ledger and rejects limits that exceed the parent.
- **Device policy consistency**: device I/O configuration participates in the configuration
  digest and snapshot. An injected `DeviceIoGovernor` must match the resource policy exactly,
  otherwise `RESOURCE_GOVERNOR_CONFIG` is returned.
- **Read-only and specialized paths**: read-only replica open, governed snapshots, repair,
  and encrypted database paths reuse the same device governor, operation observer, and parent
  memory ledger instead of creating a separate process root per subsystem.
- **Error mapping**: invalid configuration limits, read-only restrictions, or budget failures
  return configuration errors before creating the database directory, preventing an illegal
  resource limit from leaving a half-initialized directory.

---

## 3. Parent–Child Retained-Memory Ledger, RAII Budgets, and Error Model

### 3.1 `SharedMemoryBudget` and the Parent–Child Ledger

`SharedMemoryBudget` wraps an `Arc<Budget>` holding `limit`, atomic `used`, monotonic `peak`,
an optional `parent`, and optional prepaid ownership.

- **Reservations debit along the ancestor chain**: `reserve(bytes)` first reserves from the
  parent account, then performs `checked_add` and limit comparison in the current account; a
  current-account refusal rolls back the parent's temporary charge. Child limits may sum above
  the parent to allow borrowing, while the parent remains the hard aggregate boundary.
- **Releases refund along the ancestor chain**: on drop, `MemoryReservation` atomically
  subtracts from the current account and every ancestor, feeding the pre-decrease balance into
  peak observation so concurrent growth does not lose a high-water mark.
- **Observation API**: `usage()` returns `{used, peak, limit}`; `available_bytes()` is a
  non-reserving observation of the tightest remaining allowance and can change concurrently;
  authoritative admission still goes through `reserve`.
- **Account relationships**: `shares_account` tests whether two handles are the same ledger;
  `charges_to` tests whether a reservation actually debits an ancestor; `is_prepaid` /
  `prepaid_capacity` distinguish accounts whose chain has already been prepaid by a sponsor,
  where reservations do not debit the sponsor again.
- **`Retained<T>`**: reserves "value itself + control block + conservative allocation
  overhead + caller-declared heap bytes" before constructing a value; construction errors or
  unwinds release automatically. It exposes the value via `Deref` and fits nodes shared through
  `Arc` whose charge should persist until the last owner drops.

### 3.2 Ownership Transfers of `MemoryReservation`

`MemoryReservation` is not cloneable and shares ownership only with the allocation that owns
it. It supports:

- `absorb` / `absorb_from`: merges another reservation with the same account lineage into the
  current token without re-reserving or creating a transient "refunded" window on the parent;
  the borrowed variant preserves the source token intact on failure.
- `split_off`: splits a requested number of bytes into a new token without changing the total
  charged to the ledger.
- `into_prepaid_budget`: converts a prepaid charge into a sponsored child-budget cap for
  subsequent child sessions without debiting the parent again.
- `metadata_heap_bytes`: the token itself introduces no ancestor heap allocation.

These operations keep the ledger conserved when a path pays in the parent budget and later
splits or absorbs charges during construction, without introducing a new budget framework.

### 3.3 `SharedResourceBudget` and `ResourceBudget`

`ResourceBudget` is a mutable budget for one unit of work:

- Fields are `remaining_candidates`, `remaining_io_bytes`, and `deadline`.
- `consume_candidates` / `consume_io` check the deadline first and then perform checked
  subtraction.
- `ensure_candidates` / `ensure_io` preflight without consuming, allowing callers to confirm
  allowance before starting a complete plan.
- `tighten_deadline` only moves the deadline earlier and never renews it.

`SharedResourceBudget` places the budget in an `Arc<Account>` and reserves the account body
from a memory ledger at creation. It uses `try_lock`: contention returns retryable
`RESOURCE_BUDGET_BUSY`, and a poisoned lock returns `RESOURCE_BUDGET_POISONED`. `with_budget`
compares snapshots before and after the callback; if candidate allowance, I/O bytes, or the
deadline were increased or extended, the account is permanently fenced and
`RESOURCE_BUDGET_CONTRACT` is returned. It detects observable increases, not sandboxing for
native plugins; trusted callbacks should still consume, check, and tighten through the borrowed
`&mut` budget.

### 3.4 `StableError`, `Deadline`, and Budget Errors

- **Stable errors**: serializable `StableError { code, message, retryable }` lets components
  distinguish configuration errors, budget exhaustion, deadline expiration, admission timeout,
  contract violation, poisoned locks, and capacity shortage by stable `code`.
- **Deadline semantics**: `Deadline::at` preserves an already captured monotonic endpoint;
  `after` adds a duration to the current `Instant`; `unbounded` is only for synchronous
  lifecycle work without a caller deadline and must not substitute for request or background
  job deadlines; `remaining` saturates to `Duration::MAX`; `expires_within` compares monotonic
  `Instant` values directly against slack; `check` returns `DEADLINE_EXCEEDED` when expired.
- **I/O error classification**: `stable_io_error` returns an embedded `StableError` unchanged
  rather than flattening component semantics. On Linux it maps `ENOSPC` / `EDQUOT` to
  retryable `DEVICE_CAPACITY_IO`; `WouldBlock`, `TimedOut`, and `WriteZero` are retryable;
  permanent errors such as permission denial remain non-retryable.
- **Sensitive display**: `Sensitive<T>` formats via `Debug` as `Sensitive([REDACTED])`,
  preventing credentials or key material from leaking into logs.

---

## 4. Device I/O Admission, Fair Scheduling, and Deadline Propagation

### 4.1 Device Governor and Device Identity Registry

`ResourceGovernor` combines two governance planes: retained memory and directory-level device
I/O.

- `ResourceGovernor::new(config)` constructs the device governor and memory ledger and
  validates configuration.
- `memory_pool(hard_bytes)` creates child pools for upper layers, requiring the child limit to
  lie within `1..=retained_memory_hard_bytes`.
- `snapshot()` returns `config_digest` (BLAKE3 of canonical configuration JSON encoding), memory
  `MemoryUsage`, and `DeviceIoSnapshot`.
- Default retained memory is 4 GiB. Domain sub-caps include 256 MiB each for query result and
  query wire, 256 MiB for ordered identity, 512 MiB for memory consolidation, 512 MiB for page
  codec session, 1 GiB+8 MiB for index artifact load, 2 GiB for index provider, and 256 MiB each
  for paged vector and full-text queries. Every sub-cap must be nonzero and no larger than the
  process retained limit.

`DeviceIoRegistry` indexes `DeviceIoGovernor` instances by `DeviceIdentity` (nonempty, at most
128 bytes, no control characters), with a default maximum of 64 devices and a hard bound of
4,096. One device identity can use only one I/O policy within a runtime; reusing an identity
with a different policy returns `DEVICE_IO_CONFIG_CONFLICT`, and exhausting capacity returns
`DEVICE_IO_REGISTRY_LIMIT`.

### 4.2 I/O Classes, Weights, and Hard Limits

Defaults in `IoGovernorConfig` form a runnable baseline:

| Parameter | Default | Hard bound |
|---|---|---|
| `device_label` | `database-root` | nonempty, ≤128 bytes, no control characters |
| `max_inflight_operations` | 4 | 1..=1,024 |
| `max_inflight_bytes` | 4 MiB | nonzero |
| `max_request_bytes` | 1 MiB | nonzero and ≤ in-flight bytes |
| `max_queued_operations` | 4,096 | 1..=1,000,000 |
| `default_wait_millis` | 30,000 | 1..=3,600,000 |
| `deadline_slack_millis` | 5 | 0..=60,000 |
| Class weights | CommitRecovery 8 / Interactive 4 / Maintenance 2 / Bulk 1 | all nonzero, total ≤4,096 |

Validation also requires `max_inflight_operations × max_request_bytes ≤ max_inflight_bytes`,
ensuring every in-flight slot has byte capacity. Requests distinguish:

- `IoClass`: commit-recovery, interactive, maintenance, and bulk.
- `WorkloadId`: the fairness rotation unit within a class.
- `IoRequestKind`: `Data` carries a positive byte count and is classified as read or write;
  `Metadata` requires zero bytes and an unclassified direction.
- `IoDirection`: classified read, write, or unclassified.

### 4.3 Queueing, Deadline Promotion, and Fair Selection

Admission occurs through `DeviceIoGovernor::acquire(request, deadline)` and default-wait
entry points:

- When uncontended and capacity is sufficient, a same-lock direct admission avoids pushing
  light-load requests through the full ordered queue structure.
- Otherwise the request registers in a bounded waiter queue. The scheduler selects slots by
  class weights, keeps per-class workload FIFO, and combines the earliest absolute deadline
  with a configurable slack window and rotation across eligible workloads.
- A later request in the same workload cannot overtake its FIFO head even with a shorter
  deadline. Timeout or cancellation deletes precisely from the ordered index without changing
  head semantics; expired heads are pruned only when triggered, avoiding repeated scans on the
  hot path.
- Wait timeout and admission timeout produce stable retryable `IO_ADMISSION_TIMEOUT`. The
  original request deadline propagates across queue wait and service windows, while
  `deadline_slack` decides when a more urgent workload may bypass ordinary rotation.
- Queued-then-not-admitted, expired-before-delivery, completed, and failed states are accounted
  separately, so requests still waiting are not silently omitted.

```mermaid
flowchart LR
  OP["Upper-layer operation"] --> CTX["IoContext::enter<br/>class + workload"]
  CTX --> REQ["IoRequest<br/>Data/Metadata · Read/Write · bytes"]
  REQ --> ADM{"DeviceIoGovernor::acquire"}
  ADM -->|"no waiters and capacity available"| FAST["same-lock direct admission"]
  ADM -->|"queueing required"| Q["bounded waiter queue<br/>class weights · workload FIFO"]
  Q --> SEL["scheduler selection<br/>deadline promotion · slack window"]
  SEL --> PERMIT["IoPermit / operation scope"]
  FAST --> PERMIT
  PERMIT --> STREAM["GovernedReader / GovernedWriter<br/>directory batching · metadata operations"]
  STREAM --> DEV["underlying file I/O"]
  DEV --> REL["release in-flight ops and bytes<br/>on completion or failure"]
  REL --> SNAP["device / operation observer snapshot"]
```

### 4.4 Scopes, Operation Observation, and Streaming Wrappers

- **Thread-local context**: `IoContext::enter` pushes `{class, workload}` onto a thread-local
  stack and returns a non-`Send` guard; normal return, unwind, and out-of-order drop restore
  the previous context. Borrow conflicts return `IO_CONTEXT_STATE`. `current_io_context_or`
  allows callers to supply a fallback.
- **Operation observer**: `DeviceIoOperationLimits` bounds one request-level operation with
  `maximum_admitted_data_bytes` and `maximum_metadata_operations`; `DeviceIoOperationObserver`
  produces `DeviceIoOperationReceipt`. `OPERATION_OBSERVER_MEMORY_BYTES` puts the observer
  itself into the parent memory ledger. Once the scope ends, callers can seal and verify that
  the sealed receipt matches the earlier one.
- **Streaming wrappers**: `crates/resource-governor/src/stream_io.rs` provides
  `GovernedReader` / `GovernedWriter`, admitting in windows of `max_request_bytes` and charging
  actual completed read/write bytes to data/metadata respectively. `read_exact`, `write_all`,
  `write_all_vectored`, and metadata helpers retry short writes/EINTR under deadline and byte
  caps and return stable errors.
- **Directories and cleanup**: `governed_directory` traverses with a fixed batch size of 64
  entries, 4096-byte path cap, 255-byte name cap, and conservative memory quote.
  `directory_cleanup` and `tree_cleanup` provide bounded removal and cleanup events, requiring
  the caller to hold namespace validation and exclusive mutation control.

### 4.5 `IoContext` Propagation and the Durability Barrier

`DurabilityBarrier` brings synchronization of multiple open files into one I/O and memory
ledger:

- `maximum_participants` is constrained to 1..=8, and `MAX_SYNC_FILES = 4,096` bounds how
  many files a single barrier can sync.
- `required_memory_bytes` computes worker-thread stacks and fixed control overhead from the
  participant count, and reserves from the caller memory ledger before starting any sync.
- `sync_files` captures the caller's write-operation permit, validates write admission and
  deadline, runs `sync_all` on the `FileSyncBackend` across participants, and returns a
  `SyncBarrierReceipt` with synced file count, participant count, and governed memory charge.
- The backend is injectable; the default `BlockingFileSync` calls `File::sync_all`. `Ok`
  explicitly means that exact file is durable; queued or merely submitted work is not
  completion.

---

## 5. Capacity Observation, Emergency Reserve, and Publication Admission

### 5.1 Filesystem Capacity Observation

`filesystem_capacity(path)` reads writer-visible free blocks `f_bavail` and allocation unit
`f_frsize` via `statvfs` on each call, computes `available_bytes` with checked multiplication,
and returns `{available_bytes, allocation_unit_bytes}`. Rules:

- A zero allocation unit or byte multiplication overflow returns non-retryable
  `DEVICE_CAPACITY_OBSERVATION`.
- A legitimate zero remaining space returns 0; whether a write is allowed is decided by
  upper-layer capacity reservation and emergency reserve.
- Every call samples fresh state, does not cache old samples, and does not treat equality
  across two calls as a filesystem invariant.
- Callers must bind the path to an already validated device identity first. This observation
  is not a quota and does not promise that a later sample will match.

### 5.2 Device Capacity Admission and Emergency Reserve

`DeviceCapacityGovernor` (exposed through the device governor) admits before writes or
publication based on one sample:

- It computes `reserved_bytes + requested_bytes + emergency_reserve_bytes` and requires the
  sum not to exceed `available_bytes`; shortfall or overflow rejects with retryable
  `DEVICE_CAPACITY`.
- Requested bytes must be nonzero. Successful admission returns a `DeviceCapacityPermit` whose
  drop releases the reservation; `reserved_bytes` and `peak_reserved_bytes` track active and
  historical peaks.
- `DeviceCapacitySnapshot` records `admissions`, `rejections`, `observations`,
  `last_available_bytes`, `last_required_bytes`, `last_emergency_reserve_bytes`,
  `last_headroom_bytes`, and `low_headroom_admissions`.
- `DeviceCapacityPressure` distinguishes `Unknown`, `Normal`, `Low`, and `Rejected`: when
  headroom after all permits, this request, and its emergency reserve is smaller than this
  request, admission still succeeds but is marked `Low`, meaning the same observation cannot
  cover another equal request.

The emergency reserve is a conservative gap among governed writers on the same device, not a
filesystem-level reservation. External processes, bursts between samples, and kernel delayed
write-back can still change available space.

### 5.3 Publication Fence and Recovery Status

`crates/common/src/publication.rs` provides a sticky recovery fence for externally serialized
durable pointer publication:

- `RecoveryFence::begin()` starts the standard three-phase publication: `PointerReplace` →
  `DirectorySync` → `MemoryInstall`. Phase order is enforced by the API, and only explicit
  `complete()` after `memory_install` is healthy.
- `begin_io(phase)` lets callers order other protocols themselves, supporting `DataWrite`,
  `DataSync`, `RotationRead`, `FileCreate`, `FileSync`, `RecoverySync`, and other phases.
- An incomplete attempt records its first failed phase on drop and permanently marks the fence
  unhealthy; later publication or I/O returns `RECOVERY_REQUIRED` until the upper layer
  completes recovery. Successful completion never clears an old fence.
- The fence owns no publication lock and does not replace transactions or directory sync
  protocols; callers must hold their serialization lock across pointer replacement, directory
  sync, and memory installation.

### 5.4 Metrics and Observability

Resource governor snapshots place configuration digest, memory usage, and device I/O
observations in one structure:

- Memory exposes `used`, `peak`, and `limit`, consistent with the parent ledger basis.
- Device metrics expose per-class wait, admission, completion, failure, cancellation, bytes,
  deadline promotion, and timeout counters, plus in-flight operations/bytes and queue depth.
- Operation observers report admitted data bytes, metadata operation count, and completed
  read/write/unclassified bytes for the current operation.
- Capacity metrics expose single-sample results and pressure classification. These snapshots
  are diagnostic and verification inputs, not locks or guarantees for later admission.

---

## 6. Primitive Types, Scalars, Intervals, and Order Statistics

### 6.1 Identifiers and Domain Types

`crates/types` generates string identifiers such as `TenantId`, `ResourceId`, `IndexId`, and
`ProviderId` with a macro:

- `parse` rejects empty or whitespace-only values and values longer than 4,096 bytes, returning
  stable `INVALID_ID`.
- Identifiers implement `Clone`, `Eq`, `Ord`, `Hash`, and serde serialization, fitting map keys
  and canonical sort keys.
- `allocation_bytes` exposes owned heap bytes; collection and allocator overhead are charged
  separately by the owning layer.
- `crates/types` also provides existing object-reference resolution helpers associated with
  resource IDs, keeping ID semantics consistent across layers.

### 6.2 Scalars and Constants

`crates/scalar` avoids binary floating point for canonical ordering and stores an exact
decimal representation:

- `OrderedNumber` consists of a sign, significant digit string, and exponent. `parse` rejects
  leading zeros, invalid exponents, multiple decimal points, and empty mantissas;
  normalization strips trailing zeros and adjusts the exponent.
- `Ord` first compares magnitude (significant length plus exponent), then significant digits
  and sign, so forms such as `0.1` and `1e-1` yield the same canonical value and deterministic
  order. Zero canonicalizes to unsigned `0`.
- `OrderedScalar` is a tagged enum of number and string. `from_json` accepts only JSON numbers
  and strings, and `allocation_bytes` reports owned heap bytes.
- `lexical_prefix_upper_bound` computes the exclusive upper bound for a UTF-8 prefix,
  skipping surrogate ranges and returning `None` when no finite successor exists.
- `common::database_format` stores encrypted root magics with `format`, `wal`, and
  `encryption` fields plus version parsing, serving as the basis for startup format
  recognition.

### 6.3 Interval Index and Weighted Order Statistics

`crates/interval` provides a deterministic AVL interval index without `unsafe`:

- Keys are half-open `[start, end)` intervals, where `end = None` means positive infinity.
  Nodes cache `max_end` and subtree height to prune point queries.
- `IntervalIndex<V>` supports insertion, removal by start, containment checks, `visit_point`,
  and full traversal, plus `verify` to check ordering, height, `max_end`, and subtree counts.
- `closed_ranges::peak_overlap` in `crates/common` computes the maximum overlap peak over
  closed interval sets for range-resource and conflict statistics.

`crates/ordered-statistics::WeightedIndex<K>` maintains an ordered mapping from keys to
nonzero `u64` weights:

- Each subtree caches weight sum and key count, supporting logarithmic `prefix_weight`
  (optionally inclusive) and `range_weight` queries.
- Zero-weight keys are removed, so `len` counts distinct live keys.
- `prepare` normalizes all deltas and checks overflow, underflow, and duplicate keys before
  producing a `PreparedUpdate`; `commit_prepared` verifies the index has not changed before
  atomically applying, with `apply` as a convenience wrapper. Serialization rejects zero
  weights and duplicate keys.

### 6.4 Range Watermarks, Catalog Scans, and Bounded Caches

- **Range watermarks**: `KeyRange<K>` validates nonempty increasing order at construction.
  `WatermarkBand<K, V>` is untrusted wire data until accepted by `RangeWatermarks::from_bands`.
  Coverage must be unbounded at both ends, contiguous, and have unequal adjacent watermarks;
  the result shares an immutable `Arc` root and records minimum/maximum watermarks. The entry
  limit is not a budget for key-owned heap memory or process RSS.
- **Catalog scans**: `CatalogScanCursor` represents progress, not mutation authority.
  `visit_window` examines at most `MAX_CATALOG_SCAN_EXAMINED = 256` entries per call, accepts
  cursor `after` and `upper`, validates catalog instance and scan-context identity, and caps
  key/context heap bytes at 64 KiB. Continuation cursor transfer moves the charged owner.
- **Bounded cache**: `BoundedCache<K, V>` combines a maximum entry count with a
  `SharedMemoryBudget`. Loader-declared `heap_bytes` cover result-owned heap and scratch; cache
  entries reserve a conservative fixed node/entry allowance. Values pinned externally via
  `Arc<Cached<V>>` remain charged until the last owner drops. Usage statistics include hits,
  misses, loads, load errors, duplicate loads, evictions, and bypasses.
- **Ordered fingerprint table**: `OrdinalProofTable` stores ordinal fingerprints in pages of
  4,096 entries, allocating the page directory and entries within a byte limit and parent
  memory ledger without retaining raw payloads.

### 6.5 BLAKE3 Digests and Checksum Kernels

- `Digest` represents a hex digest with an algorithm tag as `{algorithm, value}`, with built-in
  BLAKE3 construction and byte conversion. Configuration parsing can opt into strict
  deserialization with `deny_unknown_fields`.
- `common::checksum` implements format-stable CRC-32/ISO-HDLC (not CRC32C and not an
  authentication code). `Crc32Mode` supports `Auto`, `Portable`, and `Hardware`, parsed from
  environment/CLI. When a hardware backend exists, `Crc32Kernel` self-checks against the
  portable authority; failure falls back under `Auto` and returns `CRC32_SELF_CHECK_FAILED`
  under `Hardware`. `hash(bytes)` and incremental `Hasher` share the same kernel.
- CRC fields in storage and publication paths keep IEEE cross-architecture consistency, with
  the portable implementation as format authority.

---

## 7. Graph Topology, Membership, and Persistent/Authenticated Maps

### 7.1 CSR/CSC Topology Representation

`crates/graph-topology` provides deterministic compressed sparse row/column representations:

- Input is `TopologyEdge<V, E>` with edge ID, source vertex, and optional destination.
  `destination = None` means the edge participates only in the outgoing direction.
- Building sorts by edge ID, then creates stable vertex dictionaries and edge ordinals and
  outputs `TopologyParts`: vertex array, edge array, CSR offsets and edge ordinals, CSC offsets
  and edge ordinals. The default uses 64-bit offsets; the `compact` submodule provides 32-bit
  compact offsets.
- `CsrCscTopology` supports `build`, `from_parts`, `parts` / `into_parts`, ordinal-based vertex
  and edge access, ID lookup via `edge_by_id`, `outgoing` / `incoming` adjacency slices, and
  `verify` consistency checks.

### 7.2 Compact Offsets, Construction, and Verification

- Adjacency construction uses a three-stage count, prefix-sum, then reverse-placement flow:
  it reuses trailing counter slots in the offset array, and reverse insertion preserves
  ascending edge ordinals within each row.
- Offsets and degrees use checked addition and conversion to `u32` or `u64`. Overflow returns a
  stable limit error; invalid vertex ordinals or inconsistent counts return corrupt errors.
- `from_parts` re-verifies monotonic offsets, edge ordinal ranges, source/destination ordinals,
  and dictionary consistency, rejecting hand-built out-of-range, duplicate, or truncated
  structures.
- This crate stores topology only; it does not define graph semantics, traversal policies, or
  authorization. Index and graph-analytics layers build concrete views on top.

### 7.3 Membership Filters

`crates/membership` provides versioned, optional full-key membership filters:

- The envelope has a fixed 32-byte header with magic `CVMBFL01` and an encoded maximum of
  `32 + 1 MiB`. Fields include algorithm ID, algorithm version, hash ID, key count, and body
  bytes; reserved fields must be zero, and invalid or non-canonical envelopes return corrupt
  errors.
- `Fingerprint::for_key` uses a domain-separated BLAKE3 128-bit fingerprint. Registered
  algorithms must be deterministic and never reject an inserted key, and must bound owned and
  scratch memory during streaming builds via `maximum`.
- The built-in `BlockedBloom12` uses about 12 bits per key, 64-byte blocks, and eight
  multiplicative salts for masks; lookup probes a block without allocation.
- `FilterRegistry` registers and looks up algorithms by `(id, version)`, and `FilterView`
  validates envelope and algorithm before reporting `may_contain`.
- A filter is never authoritative storage: `false` means the key definitely does not exist;
  `true` only means it may exist, and a hit still requires an authoritative point read.

### 7.4 Persistent Immutable Maps and Authenticated Maps

- **`PersistentMap<K, V>`**: an immutable AVL tree of `Arc<Retained<Node>>`; root clones do
  not copy keys, values, or nodes. Each insertion/removal allocates new path nodes charged to
  the shared memory ledger, and old-version nodes refund when their last reference drops. It
  provides first/last, point lookup, floor, ordered cursors, and a floor helper for compound
  `(A, B)` keys.
- **`AuthenticatedMap`**: a prefix-compressed authenticated KV tree of nodes with 32-byte keys
  and digests, node magic `CGAMAP01`, and leaf/branch hashing under the
  `cognivium.authenticated-map.node.v1` domain. Branches record the first differing bit and
  left/right child digests; the empty root is a fixed domain hash.
  - Bounds: one value is at most 16 KiB, a node at most 43+16 KiB, a proof at most 257 nodes, a
    batch at most 4,096 keys, and the owned working set at most 128 KiB.
  - SPI: `NodeSource` visits bounded nodes individually or in batches, must enforce byte bounds
    and the same deadline, and may not fall back to unbounded storage reads; the batch API may
    not degrade into per-point reads.
  - Capabilities: `AuthenticatedProof` verifies path proofs against a root, `PreparedUpdate`
    produces canonically encoded new nodes, and `AuthenticatedValues` supports bounded batch
    reads and visitation.
  - Security precondition: the caller must obtain and fence the "current root" from an
    independent authority. This kernel does not authenticate users or decide which root should
    take effect.

---

## 8. External Sorting, Integrity Trees, Page Codecs, and Portability

### 8.1 External Sort Plans and Runtime Admission

`crates/external-sort` frames sorting as auditable plans and resource receipts:

- `SortPolicy` defaults: 8 MiB run memory, at most 65,536 records per run, fan-in 16, at most
  16,384 initial runs, at most 16 merge passes, 256 KiB I/O buffer, 256 KiB run block, Raw
  compression, Durable scratch runs, 256-row output batch, and `Identical` duplicate policy.
  Run memory bounds are 64 KiB..1 GiB, I/O buffers 4 KiB..8 MiB, and run blocks
  16 KiB..1 MiB.
- `SourceShape` declares record count, total key/value bytes, and maximum single-record bytes.
  `SortPlan::build` validates shape consistency and computes records per run, initial run
  count, merge passes, encoded bytes, run block count, scratch and final output bounds, maximum
  operation memory, and namespace object count.
- `ExternalSortAdmissionPlan` and `ExternalSortRuntimeAdmission` bind the plan to
  `PageCodecRuntime`, parent memory, device I/O permits, and capacity receipts before creating
  a workspace.
- Small inputs can use `ResidentSorter` to avoid unnecessary spill.

### 8.2 Sort Run Format, Merge, and Fault Injection

- **Run files**: fixed 80-byte headers, 128-byte footers, and a 12-byte CRC in each record
  prefix. Run block headers are fixed 128 bytes with format version, descriptors, and
  statistics. `RunWriter` / `RunReader` and streaming writers handle short reads/writes,
  `Interrupted`, and reject truncation or trailing bytes.
- **Compression**: `RunCompression` supports Raw, LZ4 fast, and Zstandard level 1. Run blocks
  carry codec receipts and uncompressed/compressed statistics. Raw remains the default;
  compression gains must pass correctness and performance gates before enabling.
- **Multiway merge**: merges runs under fan-in and merge-pass bounds, supports `Reject`,
  `Identical`, `KeepFirst`, and `KeepLast` duplicate policies, and yields `SortedOutput` /
  shared iterators.
- **Scratch namespace**: `ScratchRoot` uses the `.cognivium-sort-` prefix, owner files,
  exclusive gates, and a path-length limit. `reconcile` scans and removes interrupted
  workspaces under parent-memory reservation, validates before mutating, and syncs directories
  after mutation. Defaults allow at most 64 workspaces and 65,536 entries per workspace (hard
  bounds 1,024 / 1,000,000).
- **Optional encryption**: `ScratchEncryption` binds `KeyProvider`, key ID, database ID,
  security domain, and generation, reuses `envelope-immutable` encrypted container streams, and
  charges encryption expansion, file overhead, and concurrent-reader memory bounds to the plan.
- **Faults and telemetry**: `FaultController` injects Error, panic, standalone process exit,
  partial writes, read errors, and corrupt reads at multiple sort/merge/cleanup mutation
  points. `ExternalSortIoTelemetry` meters logical/physical read/write bytes and call counts.

### 8.3 Chunked Integrity Trees

`crates/integrity-tree` is a provider-neutral chunked Merkle tree kernel:

- **Format and algorithms**: current format version 1; built-in `blake3-binary-v1` (ID 1,
  version 1). Extension algorithm IDs start at 1024; the registry holds at most 64 algorithms,
  names up to 48 bytes, and algorithm configuration up to 1,024 bytes. Leaf/parent hashes are
  domain-separated and bound to ordinal and level; odd layers use unary parents.
- **Shape and limits**: leaf sizes must be powers of two in 64 KiB..64 MiB.
  `TreeBuildPlan` / `TreeExternalBuildPlan` / `TreeReadPlan` / `TreeShapePlan` freeze resource
  and structure plans with checked leaf/node/level/header/sidecar/memory bounds.
- **Building**: the resident builder scans payload once sequentially. `build_tree_external`
  uses fixed 64 KiB read/write buffers to write each layer's digests into private governed
  scratch, then reduces layers sequentially and streams the sidecar byte-identically to the
  resident builder.
- **Reading and proofs**: `TreeIndex` provides both resident and paged backends. Before the
  first proof, paged reads sequentially verify the complete sidecar and build a paged strong
  digest directory; evicted pages are re-authenticated on reload. It provides range
  verification, full scrub, `AuthenticatedRangeProof`, `FullPayloadProof`,
  `ProgressiveRangeProof`, layered difference reports, and deadline-bearing variants.
- **Boundaries**: the default 64 MiB sidecar limit is an explicit format/I/O boundary, not
  complete resident memory; opening or verifying a range does not mean payload has been read.
  The current cross-architecture golden has only run locally on x86-64; native ARM64 generation
  and bidirectional consumption remain an open gate.

### 8.4 Page Codecs, Integer Codecs, and Portability

- **Page codec registry**: built-ins are Raw=1, Zstd level 1=2, and LZ4 fast=3 at version 1.
  Extension IDs start at 1024; at most 256 codecs and 48-byte names. `PageCodec` must declare
  `maximum_encoded_bytes` and retained-memory bounds for encoder and decoder sessions;
  implicit growth is not allowed.
- **Session runtime**: `PageCodecRuntime` charges session construction and retained codec
  memory to the parent memory ledger. `DEFAULT_ISOLATED_SESSION_MEMORY_BYTES = 512 MiB` is
  only for isolated/compatibility entry points; production composition roots should share one
  runtime and use `shares_session_memory` to reject split accounting. `PageCodecEncoderPool` /
  `PageCodecDecoderPool` reuse sessions by codec key and refund reservations on drop. The
  compression probe registry provides deterministic compressibility sampling.
- **Integer column format**: `CVIBPC01` / `CVIBPF01`, version 1, fixed 80-byte header,
  40-byte directory entries, and 44-byte footer; each block of 128 values uses Raw or FOR
  bitpack. `IntegerCodecLimits` bounds value count, block count, and encoded bytes.
  `IntegerCodecRegistry` includes built-in `for_bitpack` (ID 1, version 1) with extension IDs
  from 1024. Encoding returns `EncodedIntegerColumn` and a receipt; decoding supports optional
  selection and verification.
- **Kernel policy**: `IntegerKernelPolicy` supports `Auto`, `Portable`, and `Hardware`. Because
  no integer SIMD kernel has passed the native production gate, `Hardware` fails closed and
  `Auto` honestly reports the `portable_scalar` backend and fallback reason.
- **Portability**: CRC uses a cross-architecture IEEE implementation with portable authority;
  membership envelopes, authenticated map nodes, tree sidecars, and integer columns use fixed
  endianness and canonical encoding. Current fixtures and tests run mainly locally on x86-64;
  dual-native and cross-format exchange still require verification at release milestones.

---

## 9. Streaming I/O, File Locks, Private Files, and Process Boundaries

### 9.1 Positioned Reads and Streaming Integrity Utilities

- **Positioned reads**: `PositionedRead` is the minimal seam for one positioned backend
  attempt; implementations must perform exactly one attempt and never write beyond the returned
  byte count. `read_exact_at` builds a complete-read state machine on top, recording
  `PositionedReadReceipt` (backend calls, bytes, interrupts, and short progress) and classifying
  errors into stable `PositionedReadError`.
- **Deadline reader**: `DeadlineReader<R>` checks the same monotonic deadline before every
  delegated read or seek, with no hidden thread or timer; it fits outside readers already
  bounding individual backend requests.
- **Integrity writers**: `DigestWriter` computes only BLAKE3 and byte count, retaining no
  payload. `DigestingWriter<W>` updates the digest only for bytes actually accepted by the
  destination (only the committed prefix on short/erroring writes). `DigestReader<R>` counts
  and hashes a read stream.
- **Single-pass copy and exact read**: `blake3_copy_exact` copies in one pass with a fixed
  64 KiB buffer and returns `FileIntegrity { bytes, digest }`; destination sync and publication
  belong to the caller, and failure may leave a partial destination that must never be
  published as complete. `blake3_read_exact` rejects trailing bytes beyond the declared length.
  `write_all_vectored` avoids concatenating payload copies, retries `Interrupted`, and handles
  arbitrary short writes.
- **Read observation**: `ReadOperationReceipt` distinguishes resident reads from source reads.
  For `backend: Option<_>`, `None` means at least one non-resident source did not expose
  positioned backend work; merging preserves "unknown" rather than converting it to zero.
  `ReadOperationScope` is a non-cloneable, externally immutable RAII forwarding boundary that
  prevents forwarding the same local receipt twice.

### 9.2 File Locks and Exclusive Gates

- **`OwnedFileLock`**: `acquire` / `try_acquire` take shared or exclusive OS file locks.
  `as_file` / `as_file_mut` access the locked file without allowing extraction and abandonment
  of the underlying `File`; drop explicitly calls `unlock`. Comments note that cloned or
  fork-inherited descriptors may outlive the logical owner, so release follows the logical
  owner's lifetime rather than relying only on descriptor close.
- **`ExclusiveGate`**: the in-process exclusive gate in `crates/common` stores a single holder
  in an atomic boolean, with `try_acquire` returning an RAII `ExclusivePermit`. Resources such
  as external-sort scratch roots use it to prevent concurrent mutation within one process;
  cross-process exclusion still comes from mechanisms such as lock files at upper layers.

### 9.3 Private File Reads and Atomic Replacement

`crates/private-file` provides stable-identity bounded reads for host configuration and private
key files:

- **Identity verification**: on Unix it requires an effective owner, single link, and stable
  device/inode and modification/change times. `read_private_bytes_with_io` / text snapshot
  reads bind one file identity across the read, preventing symlink, hard-link, or concurrent
  replacement confusion.
- **Bounded reads**: capacity and byte limits are supplied by callers; token-file limits derive
  from the credentials layer's maximum bearer bytes plus newline slack, never reading unbounded
  files.
- **Injectable I/O accounting**: the `PrivateFileIo` SPI hands one metadata call and one bounded
  read to the host, letting implementations join governance without changing private-file
  identity policy. The direct default is only for paths not under governance.
- **Atomic replacement**: `replace_private_json_configuration` and the hook-injectable variant
  perform controlled replacement of private JSON configuration, returning
  `PrivateJsonReplacementReceipt` and replacement-point information. Callers still need upper
  permission and directory sync protocols.

### 9.4 Strict JSON, Directory Governance, and the Process Allocator

- **Strict JSON**: `parse_strict_json(bytes, max_bytes, max_depth, max_nodes)` rejects empty
  input, byte-boundary overflow, UTF-8 BOM, excessive depth, excessive nodes, duplicate object
  keys, and trailing content. Its three error kinds are `ByteBoundary`, `Malformed` (including
  duplicate keys and structural excess), and `TrailingContent`. Duplicate keys are rejected
  before a later value can replace an earlier one, preventing silent replacement of
  security-relevant configuration fields.
- **Directory governance**: `GovernedDirectory` opens and reads directories with fixed batch
  sizes and parent-memory reservations under `DeviceIoGovernor`, `IoContext`, and an optional
  absolute deadline; batch entries cannot be moved out without their charge.
  `directory_cleanup` / `tree_cleanup` share cleanup primitives with external sorting and
  require callers to hold namespace validation and exclusive mutation control.
- **Process allocator**: `crates/process-allocator` emits a length-bounded `BUILD_IDENTITY`
  with family, wrapper, source, TLS, and target-env fields. Non-musl targets default to the
  system allocator; musl can opt into a `mimalloc` wrapper. Only an exact, standalone
  `--allocator-build-info` argument prints the identity and exits; non-matching arguments
  continue normal startup. This identity verifies the actual program build and is not a memory
  cap or RSS proof.

---

## 10. Test Support, Current State, and Open Gates

### 10.1 Tests and Fault Injection

Foundation-layer verification centers on exact boundaries, counterexamples, and failure
branches:

- **Shared contracts**: concurrent child-ledger peaks and rollbacks, reservation absorb/split
  conservation, prepaid capacity, `SharedResourceBudget` busy/poison/contract fencing,
  `Deadline` non-renewal and `expires_within` boundaries, `stable_io_error` source preservation
  and ENOSPC/EDQUOT classification, range-watermark canonical validation, catalog-scan window
  one-below/one-above, cache budgets and pinned-value charging, and `RecoveryFence` drop
  fencing at every phase.
- **Resource governance**: every configuration hard boundary one-below/out-of-range,
  parent-memory binding and injected-policy mismatch, I/O admission timeout/cancel/expiry
  before delivery accounting, same-workload FIFO and deadline promotion with two threads,
  class-weight rotation, queue capacity and in-flight return to zero, capacity
  reserve/reject/emergency-reserve/concurrent release, single-sample filesystem capacity and
  multiplication overflow, sync-barrier file/participant/memory-reservation conservation, and
  streaming-wrapper short reads/EINTR/deadline settlement.
- **Algorithms and formats**: interval and weighted-index canonicalization and serialization
  rejection; graph topology ordering/offsets/adjacency and `from_parts` tamper rejection;
  membership envelope and bit corruption; authenticated map proofs/batch reads/node bounds/
  updates; external sort Raw/LZ4/Zstd three-arm digest equality and multi-run merge; integrity
  tree empty/single-leaf/odd-layer/sidecar/short-I/O/difference reports/external-vs-resident
  byte equality; page and integer codec unknown keys/memory bounds/kernel fallback.
- **Host boundaries**: file-lock release with duplicate descriptors, private-file identity and
  limits, strict JSON duplicate keys/BOM/trailing content, directory batching, and exact
  process-allocator argument matching.
- **Test-support crates**: `crates/testkit` provides `TestClock`, byte corruption, fault
  injection, benchmark and concurrency gates, process and resource observation, signed tokens,
  syscall audit, and WAL fixtures. `crates/index-testkit` provides black-box fault decorators
  injecting Error, panic, process exit, partial write, read error, and corrupt read during index
  build phases.
- **Evidence basis**: fault injection and process-exit simulation prove protocol and
  controllable failure branches, not hardware power loss, controller cache reordering, or
  physical media. Passing tests must bind actual source, program, input, filesystem, and
  command; local component passes cannot accumulate into whole-product certification.

### 10.2 Current State

The project is in **Production Preview**. According to `README.md` and the requirements
traceability matrix, product areas including storage, indexes, security governance,
encryption/retention/replication, Agent Memory, and SDKs are all **Partial**; resource
governance and the foundation layer support these areas and do not carry a separate product
status row:

- **Implemented with local verification**: parent–child retained-memory ledger and RAII
  reservations; shared work budget and contract fence; device I/O admission/priority/deadline
  scheduling; capacity observation and emergency reserve; sticky publication fence; durability
  sync barrier; streaming and positioned I/O utilities; exact scalars and order statistics;
  graph topology and membership filters; persistent/authenticated maps; external sorting and
  governed scratch; chunked integrity trees; page/integer codec registries and runtime; file
  locks; private files; strict JSON; and process-allocator build identity.
- **Clearly scoped but still open**: allocator RSS/cgroup and kernel page cache are not counted
  in `SharedMemoryBudget`; I/O scheduler CPU ablations cover software selection only, while
  real HDD, cold cache, queue depth 1/2/4, mixed query/maintenance interference, and end-to-end
  P99 are uncertified; capacity observation does not cover concurrent writes between samples or
  kernel delayed write-back; no integer hardware SIMD backend has passed native gates, so the
  `Hardware` policy fails closed; external-sort compression remains Raw by default; the
  integrity-tree cross-architecture golden awaits native ARM64 bidirectional verification; and
  no independent security audit is complete.
- **Boundary statement**: results on local Virtual Disk or persistent ext4 prove filesystem
  closure, not physical HDD/SSD cold/warm performance or power-loss recovery certification.
  The current host and architecture also do not automatically stand for native ARM64 or
  cross-architecture delivery evidence.

### 10.3 Open Gates and Integration Guidance

Before using the resource governance and foundation layer in production, verify each open gate:

1. **Whole-process memory and cgroups**: under cgroup 1/2/4 GiB and concurrent
   query/maintenance/backup/compaction load, compare `SharedMemoryBudget` charges against
   actual RSS, kernel page cache, thread stacks, and allocator fragmentation, and identify
   which paths attach to the common parent ledger and which still have independent roots.
2. **Physical devices and I/O tail latency**: cover cold/warm cache on genuine CMR/SMR HDDs
   with exclusive-host leaf devices, queue depth 1/2/4, deadline misses, bulk/maintenance debt,
   and full query/checkpoint/backup interference before considering default concurrency,
   weight changes, or `io_uring`/Direct I/O.
3. **Capacity and failure matrix**: real ENOSPC, quotas, concurrent writes between samples,
   controller write-back, and partial publication failure. The top-level 8 GiB verification
   capacity guard, runtime emergency reserve, and filesystem quota policy cannot substitute
   for one another.
4. **Dual architecture and cross-format**: run format producer/consumer, CRC
   portable/auto/hardware, integrity-tree golden, membership/authenticated map, integer/page
   codec, and external-sort fault matrices on the same commit under native Linux x86-64 and
   ARM64. Old source or cross-compilation success cannot replace native execution evidence.
5. **Long-soak stability and security boundaries**: 24-hour, 7-day, and 30-day stability;
   complete security audit of key material and private-file paths; call-coverage review for
   strict JSON, private files, and `Sensitive`. Governance counters cannot stand in for missing
   encryption, deletion, or external-object proofs.

Integration should follow these rules: attach every new child memory domain through
`ResourceGovernor::memory_pool` or an existing parent ledger, never create an independent
process root for local convenience; route all real data and metadata I/O through `IoContext`
and the device governor, settling on actual completed bytes; wrap pointer replacement,
directory sync, and memory installation with `RecoveryFence` before publication; complete
capacity admission before creating temporary files or workspaces and hold the permit until
release; keep unknown algorithm IDs/versions, Raw defaults, failure paths, and
cross-architecture formats fail-closed; and define external commitments by the **Partial**
status and open gates in Section 10.2 rather than by local test passes.
