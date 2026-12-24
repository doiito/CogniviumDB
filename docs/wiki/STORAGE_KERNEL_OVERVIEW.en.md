# CogniviumDB Storage Kernel Technical Documentation

> **English** · [**简体中文**](STORAGE_KERNEL_OVERVIEW.md)
>
> Read alongside the [Architecture Overview](ARCHITECTURE_OVERVIEW.en.md),
> [Engine Technical Documentation](ENGINE_OVERVIEW.en.md),
> [Retrieval and Index Layer Technical Documentation](RETRIEVAL_LAYER_OVERVIEW.en.md) and
> [Semantic and Governance Layer Technical Documentation](SEMANTIC_GOVERNANCE_OVERVIEW.en.md).
> This document focuses on the storage kernel layer: WAL (`crates/wal`), the storage SPI and local
> storage (`crates/storage-api`, `crates/storage-columnar`, `crates/storage-delta`,
> `crates/storage-local`), recovery packs and backup (`crates/recovery-pack-local`,
> `crates/backup-local`), replication and read-only replicas (`crates/replication-api`,
> `crates/replication-local`, `crates/replication-encrypted-local`, `crates/replication-mirror`),
> retention providers (`crates/retention-*`), explicit encryption (`crates/envelope-crypto`,
> `crates/envelope-kms-aws`) and resource governance on storage paths
> (`crates/resource-governor`, `crates/page-codec`). The project as a whole is in
> **Production Preview**; the storage kernel, encryption, retention and the complete replication
> lifecycle remain **Partial**. Implemented capabilities and open gates are described in
> Section 10.

---

## 1. Positioning and Boundaries of the Storage Kernel Layer

### 1.1 Position in the Architecture

CogniviumDB uses a ports-and-adapters architecture. Engine (`src/engine/`) owns transaction
orchestration, authentication and policy, knowledge semantics, query coordination and derived
indexes. The storage kernel sits below Engine and turns already-ordered commits into
**verifiable, recoverable and reclaimable durable state**, while providing the materialization
boundary for backup, recovery packs, replication, retention and explicit encryption.

This layer does not interpret Claims, Evidence, Agent Memory or tenant policy. Resource IDs, types,
schema versions and payload bytes come from above; the kernel cares about:

- Which bytes have become durable truth, and which are still unpublished preparation state?
- How do the WAL frame, storage row, Checkpoint and Manifest for one commit remain consistent?
- On crash, partial write, corruption or an unknown format, what should recovery accept or reject?
- How does a fixed snapshot remain stable while Base/Run files are replaced, compacted and
  reclaimed?
- How do backup, recovery packs, read-only replicas and retention providers verify integrity and
  generation relationships?
- How do encryption, memory, device I/O and capacity budgets enter the publication path rather than
  remaining advisory?

### 1.2 Main Responsibilities

- **WAL and recovery**: append segmented commit frames, validate CRCs and chained digests, rotate
  and seal segments atomically, maintain the Manifest, perform read-only inspection, startup
  recovery and safe truncation, and provide the retention anchor for Checkpoint.
- **Storage SPI and local storage**: implement `StorageEngine` operations `snapshot`, `prepare`,
  `publish`, `checkpoint` and `checkpoint_range`; manage immutable Base files, Delta Runs, the active
  memtable, Manifest, caches, codecs and the reclamation queue.
- **Logical-to-physical materialization**: store Put/Delete operations, history versions and commit
  sequences in an MVCC row model; support point reads by `ResourceId`, batched type scans, bounded
  ID-range pages and merging that preserves tombstones.
- **Durable publication and recovery proof**: publish Manifests through temporary files, file sync,
  atomic replacement, directory sync and recovery fences; validate structure, digests, coverage and
  content boundaries at startup, during backup and during maintenance.
- **DUR capabilities**: physical backup and read-only file verification, ordered Recovery Packs and
  WAL anchor switching, verified initial snapshot seeds, resumable replication packages, a
  read-only replica write fence, managed generation switching and reclamation of retained old
  generations.
- **Governance and security sidecars**: bounded AEAD frames and KMS context binding for encrypted
  objects; parent/child memory accounting, device I/O admission, capacity reserve and RAII permits
  for storage, WAL, recovery packs, backup, replication and retention.

### 1.3 Explicit Boundaries

- **Not a business restore proof**: `verify-backup` performs a read-only file-integrity check. It
  does not open the database, reconstruct business state, or provide a cryptographic signature or
  external custody proof. Actual restoration and migration use Engine's install path to validate on
  a private copy before switching.
- **Not a power-loss or physical-media certification**: successful sync calls, fault injection and
  process-exit simulation prove software protocol and controlled failure branches. They do not
  replace certification against real HDD/SSD power loss, write-back caches, controller reordering or
  media bad blocks.
- **Not automatic high availability**: replication provides lineage, source, term, fencing,
  digest chains, the read-only replica write fence and a manual promotion path authorized by an
  external authority. Automatic failure detection, automatic leader election, quorum, synchronous
  replication and zero-RPO claims remain outside the completed scope.
- **Not a complete encryption lifecycle**: single-object AEAD frames, encrypted WAL/storage paths,
  `KeyProvider` and lease-style key dependencies exist. Full encrypted replication/retention,
  external KMS operational boundaries, key custody and end-to-end proof of encrypted deletion
  remain open.
- **Not a complete Retention lifecycle**: provider APIs, catalog/runtime/paged support and the
  atomic worker exist, while cleanup proofs for all six physical domains, coordination of external
  holds/references and production acceptance are not yet complete.
- **Not unbounded streaming backup**: backup copying, manifesting and validation have explicit
  limits and buffering policies, but Engine still holds existing state. Full backup does not claim a
  single scan or zero additional process-wide memory.

### 1.4 Design Orientation

- **WAL is the truth of commit**: a commit is acknowledged only after the complete frame and commit
  marker have been synced. Base files, Runs and Recovery Packs are verified materializations or
  recovery layers; they cannot replace the WAL commit sequence in reverse.
- **Immutable files and generational Manifests**: data files are published once and never modified
  in place. Manifests are replaced through temporary files, sync and atomic rename. Directory scans
  never guess the active generation.
- **Fail closed**: unknown versions, unknown required columns or codecs, digest mismatches, coverage
  gaps, invalid paths, sync failures, exhausted budgets and partial publication return stable
  errors rather than silently repairing or degrading.
- **Explicit compatibility**: old WAL, Columnar, Manifest and backup formats may be read-only or
  migrated naturally according to declared rules, but cannot be downgraded in place. Format rules,
  unknown fields and reserved bits are checked strictly.
- **Budgets travel with the path**: memory, page decode, encode buffers, metadata scans, device I/O
  queues, request bytes, capacity reserve and retention time all enter admission and publication.

---

## 2. Code Structure and Module Map

### 2.1 Crate Layers

The storage kernel consists of a set of relatively independent foundation crates, with Engine as
the sole composition root.

| Module | Path | Main responsibilities |
|---|---|---|
| WAL | `crates/wal` | Segmented commit frames, fixed-header validation, CRC and BLAKE3 chains, sealing, Manifest, read-only inspection and recovery |
| Storage SPI | `crates/storage-api` | `StorageEngine`, `SnapshotReader`, `PreparedWrite`, `MutationBatch`, bounded reads and Checkpoint types |
| Columnar Base | `crates/storage-columnar` | MVCC physical rows, columnar row groups, payload page codecs, row-group cache and column codec registry |
| Delta | `crates/storage-delta` | Active memtable, frozen snapshots, immutable Runs, merge cursors and streaming sorted encoding |
| Local storage | `crates/storage-local` | Local implementation, Manifest, Checkpoint, compaction, reclamation, publication fence, encrypted storage and operational metrics |
| Recovery Pack | `crates/recovery-pack-local` | Ordered Recovery Pack format, CRC/BLAKE3, page codecs, publication and read validation |
| Backup | `crates/backup-local` | Backup manifest, strict path rules, bounded copying, publication and read-only file verification |
| Replication protocol | `crates/replication-api` | Seed, Batch, Term, Page, source/receiver state, retention acknowledgements and external promotion authorization types |
| Replication implementation | `crates/replication-local`, `replication-encrypted-local`, `replication-mirror` | Local export, paging and resumable staging, managed generation install/switch/reclaim and encrypted mirroring |
| Retention | `crates/retention-api`, `retention-catalog`, `retention-runtime`, `retention-paged` | Provider contract, generations and watermarks, reverse dependencies, paged cursors, active runtime provider and verification reports |
| Encryption | `crates/envelope-crypto`, `crates/envelope-kms-aws` | AEAD frames, object identity and KMS context, `KeyProvider` SPI and AWS KMS adapter |
| Resource governance | `crates/resource-governor`, `crates/page-codec` | Parent/child retained-memory budgets, device I/O classes and queues, capacity admission, sync barriers, page codec registry |

```mermaid
flowchart TB
  subgraph ENGINE["Engine composition root"]
    EC["src/engine/: committer / recovery / backup / replication / encryption config"]
    EB["src/engine/backup/: install / verify / publish coordination"]
    EK["encryption_profile.rs / encrypted_database_registry.rs / storage_reencryption.rs"]
  end

  subgraph CORE["Storage core"]
    W["crates/wal: SegmentedWal / WalManifest / WalRetentionAnchor"]
    API["crates/storage-api: StorageEngine / SnapshotReader / PreparedWrite"]
    SL["crates/storage-local: LocalStorage / Manifest / Checkpoint / Reclaim"]
    SC["crates/storage-columnar: PhysicalRow / RowGroup / Codec"]
    SD["crates/storage-delta: DeltaMemTable / ImmutableRun / SortedRunEncoder"]
  end

  subgraph DUR["Durability and data services"]
    RP["crates/recovery-pack-local: PackDescriptor / Writer / Reader"]
    BK["crates/backup-local: BackupManifest / Publisher / Verifier"]
    RA["crates/replication-api: Seed / Batch / Term / PromotionAuthority"]
    RL["crates/replication-local / encrypted / mirror"]
    RET["crates/retention-*: Capability / Descriptor / Runtime / Paged"]
  end

  subgraph GUARD["Security and resource foundation"]
    ENC["crates/envelope-crypto + envelope-kms-aws: AEAD / KeyProvider"]
    RG["crates/resource-governor: SharedMemoryBudget / DeviceIoGovernor / Capacity"]
    PC["crates/page-codec: Raw / Zstd / Lz4 registry"]
    CM["crates/common: Digest / Deadline / StableError / PublicationFence"]
  end

  EC --> API
  EC --> W
  EC --> RA
  EC --> RP
  EC --> BK
  EC --> RET
  EB --> BK
  EK --> ENC
  EK --> SL
  EC --> SL
  RA --> RL
  RL --> BK
  RL --> SL
  W --> CM
  API --> CM
  SL --> API
  SL --> SC
  SL --> SD
  SL --> W
  SL --> RG
  SL --> PC
  SL --> ENC
  RP --> PC
  RP --> RG
  BK --> RG
  RET --> RG
  SC --> PC
  SC --> CM
  SD --> SC
  W --> RG
```

### 2.2 On-Disk Directory and Authority Entry

A typical database root has this explicit layout; individual file names and Manifest versions are
constrained by each provider's format definition:

```text
database/
├── CURRENT                 # points to wal/MANIFEST.json, the durable truth entry
├── FORMAT                  # database format marker, like CURRENT rejects symlinks/non-regular files
├── LOCK                    # exclusive file lock on a stable inode, not removed on exit
├── wal/
│   ├── MANIFEST.json       # WAL format/generation/current/sealed/durable_head/anchor
│   ├── WAL-000001.log      # current or sealed segment
│   └── WAL-000002.log
└── base/
    ├── MANIFEST.json       # Base/Run bindings, coverage, lengths, BLAKE3 and CRC
    ├── BASE-...-.cvseg     # immutable columnar Base segment
    ├── RUN-...-.cvdelta    # immutable Delta Run segment
    └── quarantine/         # managed old files awaiting grace and budgeted cleanup
```

`CURRENT` contains only the path to the WAL Manifest plus a newline; it does not change with
Checkpoint. The WAL Manifest stores the current segment, sealed segments, `durable_head` and an
optional retention anchor. The Base Manifest independently stores Base and Run bindings. WAL is the
commit truth, so the two Manifests do not need cross-file atomic commit, but recovery must
cross-validate coverage ranges and overlapping commits to establish a consistent view. Unreferenced
files in the directory are never guessed to be the active generation. Only strictly managed,
complete files satisfying the reclamation protocol enter quarantine and physical cleanup.

### 2.3 Engine Integration Points

At startup Engine acquires the database root lock, validates authority entries according to `FORMAT`
and `CURRENT`, opens or recovers WAL, opens the storage view, validates the Manifest and file set,
cross-checks storage state against overlapping WAL records and replays the tail. On the write path,
Engine owns transaction assembly and business validation and calls `StorageEngine::prepare` to obtain
invisible preparation state. Only after the WAL frame and commit marker are synced does it call
`publish` with the durable receipt. Checkpoint, backup, recovery-pack switching and read-only replica
service are coordinated by Engine's operations and replication modules; storage crates never depend
on Engine in reverse.

---

## 3. Storage SPI, Read/Write Paths and Fixed Snapshots

### 3.1 `StorageEngine` and `PreparedWrite`

`crates/storage-api` defines a small and explicit storage contract:

```rust
pub trait StorageEngine: Send + Sync {
    fn snapshot(&self, seq: CommitSeq) -> Result<Box<dyn SnapshotReader>>;
    fn prepare(&self, batch: &MutationBatch) -> Result<Box<dyn PreparedWrite>>;
    fn publish(&self, write: Box<dyn PreparedWrite>, receipt: CommitReceipt) -> Result<()>;
    fn checkpoint(&self, target: CommitSeq) -> Result<Checkpoint>;
    fn checkpoint_range(
        &self,
        range: &CheckpointRange,
        target: CommitSeq,
    ) -> Result<RangeCheckpoint>;
}
```

`MutationBatch` is a set of `Mutation` items, each carrying `resource_id`, `type_url`,
`schema_version`, a `Put`/`Delete` operation and payload bytes. `prepare` admits a batch and builds
temporary preparation state returning an invisible `PreparedWrite`; it may block competing write or
maintenance admission, but does not create a visible commit. `publish` consumes the same preparation
capability and binds `CommitReceipt { commit_seq, durable_lsn }`, enforcing that only a durable WAL
receipt advances storage visibility. `CommitReceipt` and
`Checkpoint { commit_seq, manifest_digest }` are explicit handoff points between layers.

`SnapshotReader` provides historical reads at a fixed `CommitSeq`: point reads, batched point reads,
batched type scans, ID-range pages and governed cursors. It is not a convenience API for "read the
latest value"; it is a stable view bound to the requested sequence, the current Manifest view and
captured delta.

### 3.2 Write Path

A write receives a logical commit sequence from Engine and proceeds through these stages:

1. **Admission and preparation**: `prepare` checks write role, configuration and memory/capacity
   budgets, places the batch into preparation state and reserves memory and capacity permits. The
   preparation state is invisible to readers; if admission fails, no logical commit sequence is
   consumed.
2. **WAL durability**: Engine writes the canonicalized commit record as a WAL v2 frame. Only after
   complete header validation, payload CRC, commit marker and sync does it obtain a durable receipt.
   If write or sync outcome is uncertain, the writer enters an isolated health state and cannot
   continue as a trusted commit source.
3. **Storage publication**: `publish` validates that the receipt matches the prepared state, applies
   mutations to the captured delta/memtable view, advances the storage head and releases permits.
   A failed prepare or publish does not produce a partially visible commit.
4. **Subsequent materialization**: when the active delta reaches row or byte thresholds it freezes
   into an immutable Run. Background maintenance merges levels, and Checkpoint generates new Base
   files and updates the Manifest. Materialization lag does not change WAL commit truth, but remains
   constrained by capacity and `durable_delta_watermark` coverage.

### 3.3 Fixed Snapshots and Bounded Reads

A local snapshot fixes three things: the requested `CommitSeq`, the set of immutable Base/Run file
views referenced at that time, and the memtable/delta data captured at that time. Later Checkpoint,
Manifest replacement or old-file reclamation cannot change an old snapshot; reclamation must wait
for reader leases and must never make an in-progress snapshot lose files.

The read path is designed less around minimizing calls and more around making "how much was read,
how much materialization was triggered and how much budget was consumed" verifiable:

- **Type exclusion**: `definitely_excludes_type` returns `true` only when every physical source
  proves the type is absent. `false` means unknown and cannot be used to infer presence.
- **Point and batch reads**: point reads narrow the range using ordered row-group or Run directories
  and then locate the target version within required columns. Batched point reads enforce a
  per-row payload bound and a cumulative materialization peak; exceeding either returns a stable
  error instead of copying first and rejecting later.
- **Governed scans**: `scan_type_batches_with_options` and `open_governed_id_range` include cumulative
  source admission, deadlines and memory in the read contract. Older providers cannot degrade into
  repeated ordinary reads to pretend support.
- **Read receipts**: `StorageReadReceipt` combines an operation receipt with `StorageReadWork`
  (point batches, source groups, payload pages/extents, codec calls and bytes, failure counters and
  so on) for Engine metrics and slow-query attribution.
- **Deferred materialization**: on explicitly bound Base/Run files, reopen validates structure,
  authority metadata, range digests and page directories without reading all payload bodies. When a
  payload page is actually hit, encoded CRC, length/expansion ratio and decoded CRC are still
  validated. `Database::verify`, backup readback and explicit scrub always read everything.

### 3.4 Permissions, Roles and Read/Write Isolation

Local storage explicitly distinguishes capabilities with `read_only`, `encrypted` and recovery state.
Opening an empty directory as a read-only replica fails before creating any directory entry, `LOCK`
or WAL. Write admission and WAL append each check the role; on rejection the head and WAL bytes must
remain unchanged. Plaintext maintenance paths are separated from encrypted maintenance paths: an
encrypted instance never silently falls back to plaintext checkpoint, compaction or reclamation.
Encrypted read-only reopen requires the caller to provide an independently trusted database identity
and `KeyProvider`; keys and generations are not guessed from directory contents.

---

## 4. WAL: Segmented Frames, Durability and Recovery

### 4.1 Frame Format and Commit Marker

New CogniviumDB writes use a fixed 32-byte little-endian WAL v2 header:

| Offset | Field | Description |
|---:|---|---|
| 0 | magic `CGWL` | 4-byte magic |
| 4 | frame version = 2 | 2 bytes |
| 6 | flags = 0 | 2 bytes; unknown flags rejected |
| 8 | payload length | 8 bytes, maximum 64 MiB per frame |
| 16 | payload CRC-32/IEEE | 4 bytes |
| 20 | commit sequence | 8-byte positive number, equal to the frame ordinal derived from Manifest coverage |
| 28 | header CRC-32/IEEE | 4 bytes covering the first 28 bytes |

The header is followed by payload bytes and a fixed 8-byte `COMMIT!!` marker. A reader must validate
the complete header CRC before trusting payload length and deciding whether payload/marker are
complete; a corrupted length field must not cause a possibly committed frame to be discarded. CRC
detects accidental corruption and structural errors, not cryptographic authentication. Complete frame
chains are bound by a BLAKE3 chain and Manifest strong digests. The v1 20-byte header remains
readable; if a v1 complete header is followed by an incomplete payload/marker, intent is ambiguous
and `WAL_LEGACY_TAIL_AMBIGUOUS` is returned while preserving every byte without guessing a repair.

### 4.2 Segments, Manifest and Versions

WAL is organized into segments with a default target segment size of 64 MiB; a single valid large
frame may make a segment exceed the target. Sealed segments are immutable. The Manifest stores each
segment's ID, length, first/last commit sequence, frame version, content strong digest and previous
segment digest chain. Sealed IDs are strictly increasing, commit coverage is contiguous from 1, and
it matches actual frame count and v2 header sequences.

`WalConfig` defaults include:

| Setting | Default | Purpose |
|---|---:|---|
| `segment_bytes` | 64 MiB | Target segment size |
| `max_manifest_bytes` | 16 MiB | Manifest read bound |
| `max_sealed_segments` | 16,384 | Sealed segment bound |
| `max_directory_entries` | 65,536 | Directory entry bound |
| `recovery_memory_hard_bytes` | 128 MiB (max 1 GiB) | Recovery memory budget |
| `capacity_emergency_reserve_bytes` | 1 GiB | Capacity emergency reserve |

Manifest versions express compatibility rules explicitly: v1 allows only v1 segments; v2 adds
`current_frame_version` and segment `frame_version`, permits inheriting v1 sealed segments, and
requires the current segment to be v2; v3 adds the provider-neutral `retention_anchor`. Opening an
old database does not upgrade it. The first append performs prechecks, then atomically rotates and
publishes a v2 Manifest plus a new empty v2 current segment before writing business frames. Existing
old sealed segments and orphans are not overwritten, automatically deleted or rewritten. In-place
writer downgrade is forbidden.

### 4.3 Open Modes and Recovery

WAL open modes distinguish intent: `Existing` requires every active file and never recreates missing
state; `ExistingReadOnly` requires complete durable state and never modifies the namespace, rejecting
truncation even for recoverable tails; `InitializeEmpty` continues only when root `FORMAT` is absent
and emptiness is provable; `OpenOrCreate` is the standalone creatable entry. Recovery proceeds as
follows:

1. Acquire the root exclusive lock; `LOCK` uses a stable inode and is not removed on exit. Existing
   `FORMAT`/`CURRENT` must be regular files with exact content matches; symlinks and abnormal types
   are rejected.
2. When `FORMAT` exists, require the WAL directory, Manifest and all referenced segments to be
   complete. When absent, allow only provably empty initialization: sync WAL first, then publish
   `CURRENT`, then publish `FORMAT`.
3. Read the Manifest with bounds and validate each sealed segment in order in one pass: size, frame
   headers, payload CRCs, BLAKE3 chain, actual frame count and commit sequences. Any sealed corruption
   or truncation fails recovery.
4. Validate the complete prefix of the current segment. A tail shorter than 20 bytes is treated as an
   incomplete header. For v2 tails of 20–31 bytes, validate the fixed prefix first; a complete header
   must pass CRC, sequence and length checks before an incomplete payload tail is permitted. Complete
   corruption is always rejected.
5. Only when the tail is provably incomplete and truncation is allowed, first sync the current
   segment, Manifest, WAL directory and parent directory; any failure prevents truncation. After all
   succeed, sync the truncation and seek to the end of the complete prefix.
6. Open Checkpoint and validate all referenced files, reconstruct state from Checkpoint, cross-check
   each overlapping WAL payload, then replay the tail. Every payload sequence must equal its physical
   frame ordinal. Finally validate the commit sequence, full coverage and agreement with storage.
7. Handle unreferenced managed Base files with the quarantine/reclamation protocol. WAL orphans and
   temporary files are retained, not automatically deleted or activated, and remain bounded by
   directory capacity. Read-only `inspect/verify` performs no sync, truncation, creation or
   reclamation.

### 4.4 Health, Rotation and Write Isolation

WAL append and rotation must distinguish "deterministic failure, retryable" from "uncertain outcome".
When the current segment fills, success of the previous write does not depend on whether the next
rotation succeeds. Rotation atomically publishes a new Manifest and current segment. An uncertain
write, sync or rotation result puts the entire writer into an isolated health state and blocks
further commits. Callers must reopen, recover and revalidate; a transient error cannot be ignored
while appending continues. The WAL capacity path also checks directory entries, segment counts,
emergency reserve and streaming I/O budgets to avoid damaging existing commit evidence on space
exhaustion.

---

## 5. Columnar Base, Delta Run and MVCC Physical Model

### 5.1 MVCC Physical Rows

The storage layer does not store only the "current object"; it stores historical physical rows in
strictly ascending `(ResourceId, CommitSeq)` order. Each row carries at least a resource ID, type,
schema version, commit sequence, operation (Put/Delete) and payload. When reading `target_seq`, the
latest version not exceeding the target is selected from each resource ID's history; it is visible
only if that version is a Put. A Delete remains as a tombstone until no safe snapshot or merge range
needs it.

This model unifies logical deletion, historical reads, idempotent replay and cross-generation
Checkpoint reads into physical rows and Manifest ranges rather than overwrites in mutable state.
Physical row ranges, coverage and commit sequences are constrained jointly by Manifest bindings and
columnar headers. During recovery, unknown required columns, duplicate or unordered ranges, coverage
gaps or exceeded bounds fail closed.

### 5.2 Columnar Base v3

Base consists of columnar segments; each segment forms row groups of 2,048 rows by default, with
complexity and bounds defined by `ColumnarLimits`. Each row group has a fixed header, column
descriptors ordered by stable `ColumnId`, column data and a footer. Authority-style columns use
encodings suited to scanning and lookup: resource ID/type dictionaries and ordinals, per-ID commit
deltas, schema RLE, Put/Delete bitmaps, payload offsets and paged payloads. Descriptors bind codec
ID, flags, physical/logical range and CRC.

Payloads are stored in pages with a default decoded page target of 32 KiB. Raw is the default; adaptive
Zstandard level 1 must be enabled explicitly. Adaptive compression first performs an allocation-free
probe and writes a compressed page only when it is expected to compress and saves at least 12.5%;
otherwise each page falls back to Raw. Before decoding, the reader checks the absolute page bound,
encoded/decoded lengths, expansion ratio, codec and version, validates encoded CRC first and decoded
CRC second. Unknown optional columns are skipped after structure and CRC validation; unknown required
columns or codecs fail closed.

Default `ColumnarLimits` bounds include 2,048 rows per row group, at most 10,000,000 rows, at most
100,000 row groups, a 32 KiB payload page, a 128 MiB decoded group, at most 1,024 columns, 8 GiB total
payload and a 16 GiB segment. These values are implementation defaults, not implicit promises for
arbitrary configurations; all configuration is validated before open and publication.

### 5.3 Delta Memtable and Immutable Runs

The active delta stores recent un-materialized commits in a persistent map and in-memory table.
`DeltaLimits` defaults limit active rows to 100,000, active bytes to 512 MiB and retained bytes to
1 GiB. Local storage configuration further sets memtable hard limits of 1,000,000 rows / 1 GiB,
retained hard limit 2 GiB and freeze thresholds of 65,536 rows / 64 MiB. Once freeze thresholds are
reached, the memtable freezes into an immutable Run ordered by MVCC key.

Delta Run v1 outer framing stores an independent magic/version/feature, level, contiguous coverage
start/end, row count, inner length, header CRC, inner columnar segment, BLAKE3 and footer CRC. An
empty Run can prove a commit range has no mutations; every nonempty row must lie within the declared
coverage. Manifest v4 requires Run coverage to connect seamlessly from `base_watermark + 1` to
`durable_delta_watermark`. Recovery treats the durable delta watermark as the storage head,
cross-checks overlapping commits with WAL first, and then replays the tail.

### 5.4 Reads, Merging and Caching

Base files, multiple Runs and the captured memtable are merged with a stable min-heap holding one
cursor per source. After the newest version of each resource ID in the snapshot is selected,
tombstone and type filtering are applied, avoiding a full visible-ID map. Point lookups use the
ordered group `max_id` directory to narrow candidates and then a dictionary/ordinal lookup within
candidate groups. Range scans use bounded pages and cursors, allowing the caller to stop early
within budget.

The row-group cache is managed by a database-level content-key pool that bounds both group count and
estimated bytes and accounts to the parent memory budget. A complete decoded group is cached only
when its entire footprint can reside; larger active sets use MVCC-safe metadata scans and deferred
payload materialization. The cache stores neither payload bodies nor snapshot selection results; a
hit on authority metadata still re-executes canonical/MVCC decoding. Adjacent payload pages may be
coalesced into bounded extents for reuse by deferred rows in the same group. On the encode side,
cache, source buffers, lazy decode, encode buffers and scratch memory are likewise separated,
requested and released through the resource governor.

### 5.5 Format Compatibility and Migration

The current reader remains compatible with existing Columnar v2, old v1 JSON checkpoints, flat v2
and single-Base v3 historical shapes, migrating naturally on the next freeze/checkpoint rather than
rewriting files in place. New Checkpoints write Manifest v4/v5 and one or more Columnar Base v3
files. The first range-local Checkpoint writes v5, adding `range_watermarks` entries that are
complete, contiguous, non-overlapping and merged when adjacent bands share a watermark. v4 does not
accept this extension, and v5 rejects its absence.

A reader fails closed on an unknown major version, required feature/column/codec, file role,
overlapping or unordered Base ranges, or coverage gaps. Old formats and the current Manifest must use
the same watermark semantics for provenance proofs; a local maximum range watermark must not be used
to validate an old Base still saved under the unified anchor. Online migration from the earlier
single-WAL preview format and reclamation of checkpointed WAL remain disabled until dedicated
migration/retention policies are delivered.

---

## 6. Manifest, Checkpoint, Compaction and Reclamation

### 6.1 Manifest and Global Checkpoint

The Base Manifest is the authority entry for the materialized view. It stores generation, base
watermark, durable delta watermark, Base and Run bindings, file roles, format versions, row/commit/
resource ranges, lengths, BLAKE3 and CRC, plus v5 local range watermarks. A Manifest is published by
writing a temporary file, hashing its content, syncing the file and atomically replacing the target;
readers before or after replacement see only the complete old or complete new generation. Recovery
must build a consistent view from either old or new Manifest and never observe an intermediate
combination.

Global `checkpoint(target)` materializes versions not exceeding the target from active delta/Runs
into new ordered Base files, publishes a new Manifest and retains residual Runs after the target. It
requires the target to agree with the current durable head/state and advances the unified base
watermark on success; residual delta starts at `target + 1`. Checkpoint may not skip validation or
lower coverage to reclaim WAL early.

### 6.2 Compaction and Levels

Delta Runs use multi-level merging: adjacent same-level Runs reaching the fan-in threshold (default 4)
are stably merged into the next level through a streaming k-way cursor and incremental sorted
encoder, with a default maximum level of 8. When no oldest-safe-snapshot watermark exists, all
versions and tombstones are retained so compaction cannot destroy history that may still be read.
Merging, Base rewriting and Checkpoint do not load all input rows into memory: the encoder keeps
bounded buffers and cursors and reports maximum buffered rows/bytes.

Local defaults include 64 active Runs, 16 GiB total active Runs, L0 hard limit 16, 4 GiB per
compaction, 256 plan candidates, source soft/hard limits 4/8, range Checkpoint inputs of 16 files /
4 GiB / 10,000,000 rows and at most 1,024 watermark bands. Base target segments are 250,000 rows /
256 MiB with at most 128 Base segments, hard per-segment limits of 10,000,000 rows / 1 GiB, active
Base limits of 1,000,000,000 rows / 24 GiB, a 64 GiB storage directory bound and 100,000 directory
entries. Configuration validation guarantees feasible space among freeze thresholds, batch sizes,
Run/Base counts and directory capacity instead of accepting contradictory hard limits.

### 6.3 Range-Local Checkpoints and Range Watermarks

`checkpoint_range(range, target)` allows local materialization over an administrative physical
storage-key range (`CheckpointRange`). Manifest v5 records complete, contiguous, non-overlapping
half-open key ranges and their watermarks in `range_watermarks`; endpoints may be unbounded only at
the ends, and adjacent equal watermarks must merge. For each range `id`, Base contains only versions
with `seq <= W(id)` and Run contains only `seq > W(id)`, physically disjoint. Run coverage remains
contiguous from after the unified anchor to the full frontier, and a drained Run still retains an
empty time-coverage file.

A local publication does not raise the unified base watermark, so a range Checkpoint alone never
authorizes WAL removal. Global Checkpoint cannot go below any local watermark; after success it may
normalize to a single full-range watermark while retaining v5. `RangeCheckpoint` reports the range
watermark, global watermark, generation, manifest digest, stats and whether preparation froze; it is
explicitly not WAL-removal authorization. Rewriting boundary files must retain newer versions outside
the range, and historical augmentation, backup and reopen use the same provenance proof.

### 6.4 Old-File Reclamation, Quarantine and Reader Leases

Old Base/Run files retired by Manifest replacement are not immediately unlinked. Each retired file
first waits for its readers' leases to end, then moves into `base/quarantine/` under the reclaimer,
and is physically deleted according to grace period, file count and byte budgets. Startup reconciles
only strictly managed, complete and unreferenced files. Unknown files, symlinks, cross-directory
anomalies and incomplete quarantine state fail closed; the kernel never scans a directory to "guess
what to delete".

Reclamation is also bounded by output capacity plans, directory entries, per-call quarantine/purge
quotas (defaults: 256 files and 32 GiB each) and physical metrics. Physical deletion or directory sync
failure does not undo committed database state; it creates visible physical debt for later
reclamation or recovery. This separates "logically unreferenced", "safe to move" and "physically
released" into observable stages rather than one opaque deletion.

### 6.5 Publication Fence and Governance

Storage file and Manifest publication passes through a narrow adapter: target prechecks, exclusive
create, writes chunked by `max_request_bytes`, file sync, no-replace link, controlled temporary-file
removal, existing-file sync and directory sync all execute under the corresponding memory and
metadata I/O permits. The publication sequence is "write content → sync file → link target → remove
temporary → sync directory"; Manifest replacement preserves its publication fence order. Failure
before rename is retryable and retains the old generation; uncertainty after rename keeps a sticky
fence, and "returned an error" must not be interpreted as "definitely not published".

Completion by the publication governor only means software calls have returned and resource counters
are back to zero; it is not a media power-loss proof. Recovery performs `CommitRecovery`-class I/O on
the active Manifest and directory before orphan reconciliation; history augmentation and range
Checkpoint are classified as `Maintenance`, explicitly separated in metrics and priority.

---

## 7. Backup, Recovery Pack and Restore Installation

### 7.1 Physical Backup

Backup runs under a fixed commit lock, a contiguous WAL view, a storage maintenance lease and index
binding. It binds an exact `commit_seq` and collects the active Base, Runs, Checkpoint, WAL
(including un-materialized tail), index Manifests and necessary control files, exporting expected
bytes and BLAKE3 for each source. Base/Run keep full structure, coverage and digest validation; indexes
export only a bounded Manifest and file proofs without re-encoding or loading a full generation of
payloads.

`BackupManifest` v1/v2 stores `format_version`, `commit_seq`, `created_at` and canonically sorted
`files` keyed by relative path, each with `bytes` and lowercase BLAKE3. Strict parsing rejects unknown
fields/versions, duplicate keys, invalid digests, path traversal, illegal path characters,
file/directory prefix conflicts and metadata limits. Default hard limits are a 16 MiB Manifest,
65,536 files, 131,072 directory entries, 1,024-byte relative paths and 16 directory levels; byte sums
must not overflow. v2 may carry optional hook trust snapshot digest and encrypted replication backup
metadata (`TailOnly` or `RetainedInventory`), but consumers must still validate identity and inventory
through the encrypted anchor and never infer restore semantics from directory existence.

Publication copies according to plan and cross-checks source/target digests, syncs and bounded
reads back data files, verifies that target WAL and Manifest fully cover the fixed snapshot, then
syncs the temporary Manifest, renames it and syncs root and parent directories. Only after the final
Manifest sync is the backup complete. Failed directories are retained, existing targets are refused,
and Unix permissions are 0700 for directories and 0600 for files. A sync error after rename may mean
the backup was already published and must not be described as definitely absent.

### 7.2 Read-Only Verification and Restore Installation

`verify-backup` does not open the database or repair anything. It only reads and checks the Manifest,
actual file set, sizes and digests, rejecting missing/extra files, links/special files, duplicate keys,
unknown fields and metadata bounds, and explicitly reports scope `file-integrity`. It does not verify
business-state reconstruction, WAL replayability, cryptographic provenance signatures or external
custody proofs; those require Engine recovery, KMS trust and external custody systems together.

Restore installation is validated on a private copy by Engine before switching. `BackupInstallMode::Restore`
installs an already verified ordinary backup. `Migrate` additionally runs Checkpoint on the opened
format and verifies a fresh reopen, returning an install receipt with source format, commit sequence,
manifest digest, source bytes and whether it checkpointed. Installation accepts only ordinary
writable database configuration and does not take over keys of an encrypted instance or a read-only
replica role. Encrypted backup needs the corresponding encrypted restore path and key identities
provided by a trusted caller.

### 7.3 Recovery Pack Format and Publication

Recovery Pack is an ordered recovery materialization layer independent of WAL, storage and Engine,
used to avoid unbounded sequential replay of a full WAL. Format v1 uses explicit little-endian,
fixed widths and checked arithmetic: a fixed file header declares magic/version/header bytes, flags,
target decoded page size, first/last commit, record count and reserved fields. Unknown flags or
nonzero reserved fields are rejected. Ordinary pages default to 64 KiB and a single record is at most
64 MiB; 1 MiB is the configurable but always bounded maximum decoded page size. File/page/record
headers use CRC-32/ISO-HDLC, and the whole file is bound by BLAKE3.

`RecoveryPackConfig` defaults are 64 KiB pages, 64 MiB records, a 1 TiB maximum file, 1,000,000,000
maximum records, 65,536 directory entries, expansion ratio 64, minimum compression savings 64 bytes
and Raw encoding (with explicit adaptive Zstandard level 1 option). A compressed page is marked
compressed only when both the savings threshold and expansion limit are satisfied; otherwise each
page falls back to Raw. A Raw page traverses payload once after confirming encoded/decoded CRCs are
equal. File identity is not a signature or external proof for untrusted media.

Publication follows `create_new` temporary file → flush → file sync → no-replace link → remove
temporary → directory sync, returning a `PackDescriptor` only afterward. The descriptor includes
format version, file name, bytes, digest, first/last commit, record count, page size, page count,
raw/compressed page counts and compression policy. Directory, file name, regular-file identity,
entry count and cumulative bytes are hard bounded. The reader visits records as a stream without
collecting the whole pack's business records.

### 7.4 Cross-Proof Between Checkpoint and Anchor

A Recovery Pack stores only contiguous `(commit_seq, canonical durable-record bytes)` and does not
understand business JSON semantics; Engine owns canonical ordering of business records and
Checkpoint comparison. The safe order for a full-database Checkpoint is:

1. Complete and verify the storage durable checkpoint.
2. Generate a new pack sequentially from the old pack plus WAL tail, and fully read back the pack.
3. Cross-prove each durable record in the pack against the storage snapshot and verify continuity
   of `1..D`.
4. Atomically switch to the WAL Manifest v3 retention anchor, anchoring commit `D`, provider
   identifier, file path, format version, bytes, digest, first/last commit, record count and provider
   descriptor.
5. Only then physically reclaim old packs and WAL segments no longer retained.

With anchor commit `D`, retained WAL must begin contiguously at `D + 1` and rebuild its digest chain
over the retained set; a recovery head with empty tail remains `D`. The anchor may advance only when
a full-database Checkpoint target equals the current WAL/State head. Range Checkpoints, ANN/full-text
watermarks and in-memory State are never reclamation evidence. Startup proof budgets the pack prefix
and actual WAL tail allocation under the shared `proof_budget_bytes`, fully validates the active pack
first, then reconciles unreferenced pack/WAL orphans. Deletion or directory sync failures create only
observable physical debt. `verify` reconstructs complete business state from pack + tail. Backup
fixes and copies active pack plus retained WAL with strong digests, proving `1..H` continuity again
before publishing the target.

```mermaid
flowchart LR
  C["Logical commit / WAL v2 frame"] --> S["Complete frame + commit marker sync"]
  S --> P["storage prepare / publish"]
  P --> D["active delta / frozen Run"]
  D --> CP["Global Checkpoint: Base + Manifest"]
  CP --> OLD["Old pack + WAL tail"]
  OLD --> NEW["New Recovery Pack + full readback"]
  NEW --> X["Per-record cross-proof against storage snapshot"]
  X --> A["Atomic WAL Manifest v3 retention anchor switch"]
  A --> R["Old pack / WAL physical reclamation"]
  S --> B["Backup: fixed commit lock + contiguous WAL + maintenance lease"]
  B --> V["verify-backup: read-only file-integrity"]
  B --> SEED["replica-seed / ReplicationSeed"]
  SEED --> RO["Read-only replica / managed generation"]
  CP -.-> V
  R -.-> DB[("Physical debt / quarantine")]
```

---

## 8. Replication, Read-Only Replicas and Retention

### 8.1 Replication Protocol and Packages

`crates/replication-api` defines the security core so transport and HTTP implementations do not
dictate database protocol semantics. The format version is v1. `LineageId`, `SourceId` and
`ReplicaId` are bounded-length identifiers with restricted character sets. The initial
`ReplicationSeed` binds lineage, source, a nonzero term, base commit sequence and backup Manifest
digest. `ReplicationBatch` binds format version, lineage/source/term, seed digest, first/last commit,
record count, previous package digest, payload bytes/digest, page table and package digest. Each page
records ordinal, commit range, encoded offset/bytes, decoded bytes, `Raw` / `AdaptiveLz4Fast` /
`AdaptiveZstdLevel1` and decoded CRC. The page table must cover commits and payload offsets in order,
and the package digest must match the canonical digest.

Protocol bounds include at most 1,048,576 pages, 64 MiB per record and 64 MiB + 16 bytes per page;
all lengths use checked arithmetic. `PackageSource`, `PackageSink` and `ResumablePackageSink` define
page reading, package installation and resumable staging boundaries. The local spool uses private
staging, payload/Manifest/directory sync, no-replace publication and a strict reader. Resumption
tracks progress in a verified page ledger; duplicate or out-of-order pages cannot advance installed
state beyond their authority. Term transitions and fencing state (`ReplicationTermTransition`, source
and receiver states) constrain an old source from continuing to commit or an old package from
overwriting a newer generation.

### 8.2 Read-Only Replicas and Managed Generations

A read-only replica starts from a verified initial physical snapshot seed. `replica-seed` fully
validates source inventory and file digests, rejects nested, existing or corrupt targets, ensures
target files match the Manifest byte-for-byte, and supports repeat backup verify, Database verify and
read-only queries. In read-only role, opening an empty directory fails before any directory entry,
`LOCK` or WAL is created. Public commits, Checkpoint, index maintenance and HTTP writes are rejected;
HTTP writes return 409 with `retryable=false`. Before and after rejection, WAL head, segment ID,
current WAL bytes and visible objects must not change. The service does not start background index
maintenance ticks.

Managed replicas use immutable generations and atomic `REPLICA-CURRENT` publication. Online
switching separates publication authority from service authority: `REPLICA-LOCK` is the install/
publication lock and `REPLICA-SERVICE-LOCK` is the service mutex on a stable inode. An installer can
build, verify and atomically publish a new CURRENT while the service reads an old generation. The
service observes CURRENT at bounded intervals, reads only a complete old or new value, and validates
generation name, Manifest, full file inventory/BLAKE3, receiver envelope, lineage/source/seed/term and
database verify commit sequence. A candidate is either identical to the current one, or must have a
parent digest equal to the current digest, strictly increasing receiver head and revision, and matching
identity and term. Regression, side branches, identity drift or corruption retain the old active
generation and let readiness reflect refresh errors. Every query request binds one generation lease
and cannot read across generations.

Old generation reclamation is controlled by a managed inventory and references/leases. The service
only reads CURRENT and immutable generations; it never cleans staging, rewrites generations or infers
the maximum head from the directory. The installer remains the sole writer of CURRENT. `verify`/scrub
checks files and the manifest chain completely; missing or corrupt old generations are not mistaken
for reclaimable empty directories.

### 8.3 External Fencing and Manual Promotion

`PromotionAuthority`, `ReplicationPromotionChallenge`, `ReplicationPromotionAuthorization` and
`ReplicationPromotionRecord` form a versioned manual promotion core. Challenge, authorization and
record bind the old generation/receiver, new seed, authority, decision, monotonically increasing fence
token, authorization window and external evidence. Promotion is not a local program deciding a
leader/follower switch by itself; it requires explicit external authority authorization and
preserves lineage, term, digest chains and receiver head continuity.

The current implementation covers only manual promotion protected by external authorization. It does
not provide automatic failure detection, automatic leader election, quorum, consensus, synchronous
replication or zero-RPO claims. Deployment-level external fencing, old-primary isolation, split-brain
protection and a complete failure matrix remain open gates. Local success in package, read-only
replica and promotion verification does not replace cross-host deployment certification.

### 8.4 Retention Providers and Atomic Worker

`crates/retention-api` defines provider capability sets (due schedules, reverse lookups for
Artifact/Chunk/Evidence/Claim, persistent generation and full scrub), format versions, generation
descriptors, `RetentionAuthorityBinding` to an authoritative prefix, watermarks, candidates, reverse
dependencies, memory estimates and verification reports. `production_ready()` explicitly requires
both `PersistentGeneration` and `FullArtifactScrub`; an in-memory oracle alone is not production
ready. `retention-catalog`, `retention-runtime` and `retention-paged` provide catalog, generation
activation/reclamation, active runtime provider and bounded paging. When a provider is unavailable,
opening, fenced or lagging in watermark, the path fails closed and does not fall back to scanning
Engine State.

The Artifact Retention worker selects candidates and dependencies at a fixed durable head.
Candidates are strictly ordered by `(retention_until, artifact_id)` and exclude legal holds;
dependencies are stably ordered by type and full ID. `ApplyArtifactRetention` commits Artifact
tombstones, all Chunk tombstones, a new Expired Claim version and a versioned Deletion Intent
together using one WAL frame, one Storage `MutationBatch` and one commit sequence. Before writing, it
validates all predecessors in a private mutation vector and then appends the whole batch. Candidates
exceeding a generation's single-commit mutation bound or the 64 MiB operation/WAL boundary are
recorded as dependency-limit skips instead of being split into non-atomic commits. The management
entry requires an independent cleanup permission; writer capability does not imply management
permission.

The storage kernel provides the physical materialization and proof boundary here: Retention selects
candidates and business deletion intent; storage persists tombstones in commit sequence, maintains
dependencies and reclaims references. Complete cleanup proofs across all six physical domains,
external retention/legal-hold coordination and production acceptance are still in progress.

---

## 9. Explicit Encrypted Storage and Resource Governance

### 9.1 Bounded AEAD Object Frames

`crates/envelope-crypto` defines an encrypted object as a bounded AEAD frame stream for a **single
immutable object**, not a database-wide switch. The format uses magic `CGVENC01`, format version 1
and AES-256-GCM. A single independently authenticated frame has a maximum plaintext of 1 MiB, and a
sealed frame adds an 8-byte frame header plus a 16-byte tag. The object header binds `ObjectIdentity`:
database ID, security domain, object ID, generation and `ObjectKind` (Wal, Storage, Delta, Index,
Backup, RecoveryPack, Scratch, Control, Replication). Maximum header length is bounded by a 256-byte
key ID and 6,144-byte wrapped key; `KMS_CONTEXT_BYTES` generates a stable external KMS context whose
fields KMS adapters must not omit.

Data keys are generated/wrapped/unwrapped through `KeyProvider`; the caller must supply an
independent expected object identity before unwrapping. Authenticating each present frame cannot
detect a missing final frame, so the object owner must also commit and verify the expected frame
count and object digest. After truncation, crash or tail truncation, WAL/object owners must rotate
the object key and restart; an old sealer must not be reused. The optional AWS KMS adapter calls the
external KMS with a 100 ms–30 s timeout range and classifies errors without exposing keys, KMS
responses or plaintext.

### 9.2 Encrypted Database Configuration and Key Dependencies

The encrypted database profile (`DatabaseEncryptionConfig`) explicitly binds database ID, security
domain, active key ID and historical key IDs; at most 16 historical key IDs are allowed and the
encrypted database registry holds at most 32 entries. An encrypted instance maintains separate
encrypted paths and object identities for storage, WAL, indexes, semantic layer, memory and
replication, without treating a query tenant as a physical security domain. `storage-local` exposes
explicit interfaces for encrypted read-only open, encrypted writable open, encrypted Manifest/file
inventory, storage backup view, key dependency snapshot, re-encryption progress and retirement
readiness. Encrypted maintenance paths refuse plaintext checkpoint, compaction or reclamation
shortcuts.

Key dependency audit records object/generation relationships to key IDs, providing evidence for
rotation and retirement. `StorageReencryptionProgress` reports progress and remaining dependencies,
and retirement readiness is granted only when dependencies satisfy the retirement threshold. The
complete encrypted replication lifecycle (inventory/retention/ack/reclaim), encrypted deletion proofs,
backup key custody and KMS operational boundaries remain Partial; passing single-object frames and
partial database paths does not mean the full encryption lifecycle is complete.

### 9.3 Parent/Child Memory Accounting and RAII Budgets

`crates/resource-governor`'s `SharedMemoryBudget` creates a process retained-memory parent pool.
Child budgets (query result, query wire, ordered identity, memory consolidation, page codec session,
index artifact/load, paged vector/full-text query, row-group cache, metadata scan, source buffers,
encode buffers and scratch, etc.) cannot exceed the parent. The default process retained-memory hard
limit is 4 GiB; some child pools default to 256 MiB or 512 MiB, and configuration validation requires
each child limit to fit the parent. Reservations are RAII permits returned on drop; rejection happens
before expansion, avoiding allocating half the memory before reporting an error.

Storage paths separately account row-group cache, lazy decode, lazy extent, source buffer, encode
buffered/scratch and metadata scan in budgets and expose usage/peak/rejection metrics. Cache,
statistics and memtable retained memory are also bounded by provider hard limits. Here "memory" means
explicitly granted and accounted retained memory; it is not claimed to equal allocator RSS or the
whole process resident set. Whole-pipeline memory and cgroup bounds remain release gates.

### 9.4 Device I/O, Capacity Reserve and Sync Barriers

`DeviceIoGovernor` performs admission, queuing and fair scheduling per physical device label. Defaults
are at most 4 in-flight operations, 4 MiB in-flight bytes, 1 MiB maximum request size, 4,096 queued
operations, 30 seconds default admission wait and 5 ms deadline slack. Default I/O class weights are
`CommitRecovery = 8`, `Interactive = 4`, `Maintenance = 2`, `Bulk = 1`; when commit/recovery, foreground
queries, background maintenance and bulk work share a device, commit/recovery receives higher
scheduling weight. Admission deadlines are measured from acquire entry, not queue time alone, and
system-call service time is not treated as wait timeout.

Capacity governance maintains an emergency reserve for devices/directories. WAL defaults to 1 GiB,
and storage, recovery pack and backup each have a nonzero reserve setting. Output capacity plans check
remaining space and in-flight capacity before actual creation or extension, avoiding consumption of
space needed for recovery. The `DurabilityBarrier` groups up to 4,096 files and 8 participants under
resource and deadline bounds. Completion at this governance layer only means software admission,
call return and counter release; it does not prove the device cache was flushed, media is durable or
power loss is safe.

---

## 10. Test Support and Current Boundaries

### 10.1 Testing and Fault Injection

Storage-kernel verification centers on behavior and failure branches, not only happy paths:

- **WAL**: v1/v2 headers, CRC, sequence, chain digest, Manifest versions, sealing, rotation, illegal
  overwrite, deleted files, read-only inspection, truncatable and non-truncatable tails,
  `WAL_LEGACY_TAIL_AMBIGUOUS` and recovery side-effect boundaries.
- **Storage**: Base/Run format and CRC/digest corruption, unknown columns/codecs, coverage gaps, MVCC
  order, deferred materialization, page compression expansion, cache budgets, point/scan bounds,
  reader leases, quarantine/purge, range watermarks and publication fault points (including
  `FaultController`-controlled Error/Panic branches).
- **Recovery Pack and anchor**: format bounds, all header/payload checks, compression fallback,
  Error/Panic and valid retries at publication fault points, and anchor-switch matrices permitting
  only a complete old root or complete new root.
- **Backup**: manifest corruption/path traversal/duplicate keys/limits, copy and directory sync
  failures, WAL validation at a fixed snapshot, target WAL bytes and legacy fixtures, backup
  permissions and read-only verification.
- **Replication and replicas**: seed/package/page coverage and digests, resumable staging,
  duplicate/out-of-order/corrupt packages, term/fencing, unchanged WAL bytes before and after the
  read-only write fence, online generation switching, old-generation reclamation and full verify.
- **Encryption and governance**: frame/header/identity binding and truncation, key dependencies,
  publication-path permits, parent/child memory rejection, device queues/deadlines, capacity reserve,
  sync barriers and metric counter reset.

Fault injection and process-exit tests expose protocol errors and lock/publication ordering defects,
but they are controlled software simulations, not hardware power loss or controller cache reordering.
Results also depend on exact source, binary, inputs, filesystem and commands. Passing component tests
must not be repeatedly summed into full-product certification.

### 10.2 Current Status

The project is in **Production Preview**. According to `README.md` and the requirements traceability
matrix, the storage engine (WAL / columnar / MVCC / compaction / backup) and encryption, retention
and replication are marked **Partial**:

- **Implemented with local verification**: segmented WAL v2 and recovery, Columnar Base v3/Delta Run
  v1/Manifest v4/v5, fixed snapshots and bounded reads, Checkpoint/compaction/reclamation, physical
  backup and read-only verify, Recovery Pack and v3 anchor, read-only replica write fence and managed
  generation online switching, resumable replication packages and externally authorized manual
  promotion, basic Retention provider/worker, explicit encryption frames and encrypted storage/WAL
  paths, and the resource governor.
- **Scoped but incomplete**: full encrypted replication inventory/retention/acknowledgement/
  reclamation, complete six-domain physical Retention proofs, external backup/legal-hold/object-store
  proofs, KMS operations and key custody boundaries, automatic failure detection/leader election/
  synchronous RPO and high availability.
- **Boundary statements**: local virtual-disk or persistent ext4 results prove filesystem functional
  closure only, not physical HDD/SSD cold/warm performance or real power-loss recovery certification.
  Hosts and architectures in current verification records do not automatically represent native
  ARM64 or cross-architecture delivery.

### 10.3 Open Gates and Integration Guidance

Before using the storage kernel in production, verify the following open gates item by item:

1. **Physical media and failure matrix**: designated CMR/SMR HDDs, real power loss/writeback errors/
   ENOSPC, controller caches and long-soak tests. Virtual devices, warm caches and injected faults do
   not replace this evidence.
2. **Architecture and build matrix**: the same tests, production builds, cross-format read/write and
   performance results on x86-64 and native ARM64. Old source or simulator results do not replace
   native execution evidence for the current source.
3. **Time and scale**: 24-hour, 7-day and 30-day soak; cgroup 1/2/4 GiB, whole-process memory, and
   latency/memory bounds when backup/Checkpoint/compaction run concurrently with foreground queries.
4. **Encryption and retention closure**: complete encrypted replication/retention/deletion reclamation,
   KMS failure and rotation, key dependency cleanup, external deletion proofs, legal holds and
   external custody references.
5. **Replication and high availability**: deployment-level external fencing, old-primary isolation,
   split-brain protection, automatic failure detection/leader election, quorum, synchronous
   replication and RPO/RTO claims. Externally authorized manual promotion is not automatic high
   availability.
6. **Operational boundaries**: `verify-backup` covers file integrity only; backup is not a single-pass
   streaming whole-Engine operation; without encryption/deletion/external-object proofs, complete
   restore must not be claimed. `io_uring` and Direct I/O are not enabled defaults.

Integration should preserve these rules: publish storage only after WAL durability completes; drive
reads and backup from a fixed `CommitSeq`; treat Checkpoint and the WAL anchor as separate commits
requiring cross-proof; separate reclamation into logical unreference, quarantine and physical
deletion; route encryption and capacity budgets through real admission paths; and define external
commitments by the **Partial** status in Section 10.2 rather than by local test success.
