# CogniviumDB

[简体中文](README.md) | [English](README.en.md) | [日本語](README.ja.md)

> **Evidence-first knowledge database for agents**

**Status:** Production Preview (not yet GA) · **License:** Apache-2.0 · **Language:** Rust (toolchain pinned to 1.98.1)

> **Repository note**: This public GitHub repository is a source delivery exported from development version `dd66054b` and contains the database, server, SDKs, protocols, and build dependencies. The full test suite, benchmark data, and design archives remain in the development repository. Repository-scale and test figures below come from the development repository; documentation, tests, and design archives in this public repository may correspond to their own historical versions.

CogniviumDB places entities, atomic facts (Claims), Evidence, Provenance, bitemporal state (valid time + system time), and retrieval traces in **one monotonic commit sequence**, giving agents, RAG platforms, and enterprise knowledge bases a recoverable, auditable, and reproducible way to read and write knowledge.

It is not a general-purpose vector database, nor a full OLTP/OLAP SQL database. Its focus is that **every accepted fact can be traced back to evidence, every change has a deterministic order and recovery path, and every retrieval channel is re-checked against authoritative state.**

> The project is under active development and is currently at **Production Preview**. Some capabilities are complete and covered by dedicated verification, while others remain Partial or have open release gates. Use the latest requirements traceability matrix and raw verification records in the development repository as the source of truth for per-item status, evidence, and remaining gates; the [requirements traceability matrix](docs/REQUIREMENTS_TRACEABILITY.md) in this public repository may be a historical snapshot. Do not treat this project as a GA-certified production system.

---

## Why CogniviumDB

- **Evidence before conclusions**: facts need locatable Evidence; vector similarity and text hits only propose candidates, they do not directly become facts.
- **One commit sequence**: knowledge, resources, Agent Memory, audit, Outbox/CDC, and execution receipts share one monotonic `commit_seq`, enabling snapshots, recovery, and incremental consumption.
- **Bitemporal state and snapshots**: valid time is distinct from system time; current views, historical views, and fixed-commit snapshots are supported.
- **Recovery and verification**: segmented WAL, checkpoints, columnar MVCC storage, backup verification, recovery packs, and read-only replica seeding. Persistent indexes are rebuildable derivatives with exact/authoritative fallback paths kept by default.
- **Unified retrieval governance**: full-text, vector, learned-sparse, claim-graph, graph analytics, scalar, and temporal queries—plus RRF fusion, GraphRAG, and answer verification—share tenant, authorization, snapshot, and resource boundaries.
- **Conservative, explicit defaults**: advanced persistent indexes, page/recovery-pack compression codecs, and offline sparse models must be configured or enabled explicitly; capabilities that have not passed correctness and media gates do not become defaults.

---

## Core capabilities

### Evidence-first knowledge model

- **Observation → Evidence → Claim**: external observations are reviewed/promoted into Claims, with supersession, revocation, batch transitions, structured Contradiction relations (support/refute Evidence), and resolution records.
- **Verified current view**: current views check status, system snapshot, and valid time together; observations without locatable evidence or missing constraints do not enter the verified view.
- **Structured contradictions and lifecycle**: durable Contradiction relations, protection across multiple open relations, TTL and terminal-state cleanup, and exact version checks for Artifact-bound Evidence.
- **EvidenceBundle and answer verification**: `verify-answer` reports missing evidence, conflicts, and degradation in structured form.
- **ExternalProvenanceRef / ExecutionReceipt**: opaque external provenance references, digest/time/snapshot binding, and execution receipts.
- **Agent Memory**: Working / Episodic / Procedural / Reflective memory, TTL, event time, provenance, version/tombstone, feedback, review, and consolidation.
- **Semantic layer**: tenant Context compilation, Shape/Ontology, ProjectionSet, and JSON-LD / N-Quads export (full standards coverage remains Partial).
- **Resources and lifecycle**: durable Resource / Entity / Artifact / Chunk objects, optimistic versions, tombstones, historical snapshots, retention deadlines, deletion intents, and legal holds (lifecycle remains Partial).

### Durability, recovery, and replication

- **Write-ahead log (WAL)**: segmented WAL v2/v3 with magic/version/length/CRC/commit-marker frames and a continuous commit sequence. Only complete, checksum-valid frames with a commit marker are visible; mid-log corruption fails startup.
- **Columnar MVCC storage**: Columnar v3 multi-Base, Delta Runs, manifest-bound multi-Base range directories, MVCC snapshots, streaming compaction, range-local checkpoints, and staged/two-phase space reclamation.
- **Checkpoint, backup, and verification**: `verify`, `checkpoint`, `backup`, `verify-backup`, checkpoint recovery packs, and WAL retention; backups can be exchanged across x86-64 and ARM64 under CI interchange gates.
- **Consistent recovery and replicas**: `replica-seed` builds a read-only replica generation from a consistent backup; a resumable replication mirror, offline replica admin/repair tooling, Merkle-versioned integrity trees, and incremental scrub exist (Merkle V2 and related features remain at V1 by default until physical-media and dual-architecture gates pass).
- **Encryption and Retention (Partial)**: `serve-encrypted` / static multi-database instances with AWS KMS envelope encryption, encrypted index generations, key rotation, and Retention artifacts exist; complete encrypted replication, full Retention lifecycle, and external backup proof remain open.
- **Transactional Outbox / CDC**: shares `commit_seq` with business transactions and provides tenant + consumer durable cursors, idempotent acknowledgement, and lag metrics.

### Multi-channel retrieval, graphs, and analytics

- **Full-text**: in-memory eager BM25 and paged BM25 (paged directories, double CRC, optional Raw/LZ4/Zstandard codecs, external builds, and incremental catch-up).
- **Vector**: exact vector scan as the correctness oracle; paged exact layers, ANN/graph indexes, RaBitQ, PQ/OPQ quantization, and reranking paths can be enabled explicitly.
- **Learned sparse**: provider-neutral producer SPI, offline SPLADE model adapter, and paged artifacts; requires explicit model/runtime configuration (off by default).
- **Claim graph and GraphRAG**: persistent CSR/CSC Claim graph, filtered traversals, evidence-grounded GraphRAG results, and fallback paths.
- **Graph analytics**: PageRank/PPR, WCC, Louvain/Leiden, centrality, and similarity with persistent paged generations and bounded analytics jobs.
- **Scalar, range, and temporal statistics**: exact decimal/numeric ranges, prefix ranges, valid-time ordered aggregation, and exact point-in-time counts.
- **Fusion and verification**: RRF fusion, candidate budgets and deadlines, authorization and snapshot re-checking, authoritative-state re-validation, and `verify-answer`.

> Most advanced indexes do not automatically replace default paths: they are published as generations through explicit build/activate flows and enabled only after correctness, resource, and media gates are satisfied.

### Resource governance, security, and auditability

- **Memory and I/O governance**: a process-level retained-memory parent pool with child pools (memtable, WAL recovery, codec sessions, caches, index providers, query wire buffers, etc.), plus a per-device I/O governor, deadline scheduling, bounded queues, and backpressure.
- **Identity and authorization**: bearer tokens, scope and policy generations, roles/explicit allow/deny, capabilities, purpose / workspace / resource-domain constraints, and field-level/object-level policy. Policy reloads use immutable snapshots and fail closed.
- **External identity and transport security**: bounded remote OIDC Discovery/JWKS, short-lived signed capability tokens and dual-approval flows (scoped), inbound TLS 1.3 / mandatory mTLS with SPIFFE workload identity, CRL checking, and joint rotation. Client SDKs and MCP support unified mTLS settings.
- **Observability and audit**: structured traces, low-cardinality metrics, `/metrics`, query audit, Outbox/CDC, and archived failure/performance evidence. Logs do not record tokens, raw payloads, or vectors.
- **Strict engineering rules**: `unsafe_code = "forbid"`, at most 3,000 lines per file, ports-and-adapters boundaries, and the engine as the sole composition root. Changes to storage formats, APIs, authorization, or time semantics require an ADR and recovery tests.

### Interfaces, SDKs, and deployment

- **Embedded**: Rust crate `cogniviumdb` and a C ABI (C11/C++17 headers, shared/static builds, and sanitizer gates).
- **Server**: the single `cogniviumd` binary provides HTTP/JSON v1 ([`docs/openapi.yaml`](docs/openapi.yaml)), `/health/live` and `/health/ready`, and gRPC `QueryService.StreamPages` ([`proto/cognivium/query/v1/query.proto`](proto/cognivium/query/v1/query.proto)).
- **Agent tooling**: `cognivium-mcp` exposes a restricted MCP server over stdio. Default tools are read-only; write and management tools must be explicitly allowlisted, and write operations require caller-generated idempotency keys as specified by their contracts.
- **Client SDKs**: Rust, Go 1.22+, Java 8, Python 3.10+ (sync/async), and Node.js 20+ TypeScript. They send and validate `X-Cognivium-Protocol-Version: 1`, require HTTPS by default, disallow redirects and automatic retries, enforce request/response/deadline caps, and redact credentials.
- **Deployment**: single binary, non-root container image ([`Dockerfile`](Dockerfile)), [`compose.yaml`](compose.yaml), and a systemd unit ([`deploy/cogniviumdb.service`](deploy/cogniviumdb.service)). Production deployments should use TLS/mTLS, permission-restricted secret files, and a dedicated data directory.

---

## Architecture and invariants

CogniviumDB uses a **ports-and-adapters** architecture: transactions, knowledge semantics, query processing, and security policy live in a stable core; disk layouts, index algorithms, protocols, and background executors are injected through narrow interfaces. `engine` is the sole composition root. See [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) and [`docs/DESIGN.md`](docs/DESIGN.md) for module boundaries.

Key invariants:

1. Before a client receives a strict success response, the complete transaction frame has been written and synced to stable media.
2. Only WAL frames with valid checksums and a commit marker are visible; a partial tail frame is safely ignored, while mid-log corruption fails startup.
3. `commit_seq` is monotonically increasing; primary data, Outbox, and audit events share the same sequence.
4. Tenant identity comes from authenticated context, never from the request body; cross-tenant objects never enter candidate sets.
5. The verified current view satisfies status, system snapshot, and valid-time constraints simultaneously.
6. Every returned fact is linked to at least one locatable Evidence; vector similarity and text hits only handle recall.
7. Indexes are derivatives of WAL state and can be discarded and rebuilt from scratch.
8. Tombstones, TTLs, and consumer cursors are re-checked against authoritative state rather than trusting immediate index reclamation.

---

## Current status (important)

**Current stage: Production Preview — not GA and not a turnkey certified production release.**

The table below summarizes each area. Detailed per-item status, evidence, and remaining gates live in the latest requirements traceability matrix in the development repository; [`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md) in this public repository may be a historical snapshot.

| Area | Status | Notes |
|---|---|---|
| Claim / Evidence / Observation ledger | **Complete** | Durable transactions, state transitions, evidence readback, and recovery tests |
| Bitemporal current and historical reads | **Complete** | Valid-time intervals and fixed-snapshot semantics |
| EvidenceBundle / answer verification | **Complete** | Strict evidence linkage, conflict/missing/degradation handling, and `verify-answer` |
| CDC / Transactional Outbox | **Complete** | Commits with business transactions, durable cursors, idempotent ack |
| Storage engine (WAL / columnar / MVCC / compaction / backup) | **Partial** | Broad software functionality and verification; physical HDD, real power-loss/ENOSPC, whole-pipeline memory, and long-soak gates remain open |
| Indexes and retrieval (full-text / vector / graph / analytics / scalar / temporal) | **Partial** | Persistent generations, paged/external builds, and fallbacks exist; default paths remain exact/authoritative and advanced indexes are opt-in |
| Security and governance | **Partial** | Authn/authz, TLS 1.3/mTLS/SPIFFE, OIDC, signed tokens, policy, and audit are implemented in scoped pieces; some entry points and mandatory-consumption paths are still being wired, and no independent security audit is complete |
| Encryption / Retention / replication | **Partial** | AWS KMS encrypted daemon, Retention lifecycle and backup/restore, read-only replicas, resumable mirror, and scrub/repair tooling exist; complete encrypted replication/Retention lifecycle and automatic failover are not complete |
| Agent Memory and semantic layer | **Partial** | Durable Memory, TTL, feedback/consolidation, and JSON-LD export exist; complete typed responses, full standards coverage, and long-soak evidence remain open |
| SDKs / C ABI / MCP / gRPC | **Partial** | Five language SDKs, C ABI, MCP stdio, and gRPC streaming queries exist with layered gates; full typed coverage and long-term compatibility matrices are still growing |
| Distributed systems and HA | **Not provided** | No distributed sharding, consensus, automatic failover, or multi-writer cluster |

### Verification and scale snapshot (2026-12-18)

- Latest recorded test baseline in the development repository (commit `2e81aba6`): **6,962 passed / 183 ignored** for the default workspace; **7,283 passed / 198 ignored** with all features; zero failures in both. Test results are not production certification.
- Development-repository scale: **96 workspace members** (95 crates directories plus the root package); **3,259 `.rs` files and ~1.02 million lines of Rust** under `src/` and `crates/`; **1,058 ADRs** under `docs/adr/`; **1,565 Markdown files** under `docs/` (static counts on that date; this public repository is a partial export).
- The CI workflow defines x86-64 and native ARM64 quality jobs plus cross-architecture interchange checks for backups, graph artifacts, and scrub artifacts. Per-domain native ARM64 runtime, performance, and media certification are still tracked item by item in the traceability matrix.

### Major open gates

- 30-pair certification on **physical HDDs** for cold/warm reads, writes, maintenance, and mixed workloads (many current measurements come from persistent virtual disks or shared hosts and must not be extrapolated).
- **Native ARM64** runtime, performance, cross-architecture interchange, and failure evidence across all components.
- **24h / 7d / 30d soak**, real power loss, device write-back failure/ENOSPC, and hardware fault matrices.
- Bringing complete Engine State and remaining memory owners into the parent budget; controlled cgroup/RSS over-memory evidence.
- Complete typed columnar projection, full JSON-LD/RDF standards coverage, and mandatory object-policy consumption across all entry points.
- Full encrypted-replication inventory/retention/ack/reclaim, full Retention lifecycle, external backup proofs, and KMS operational boundaries.
- Independent security audit/penetration testing, supply-chain SBOM/signing, release certification, and external immutable audit/WORM.

### Known boundaries and non-goals

- No general-purpose SQL, Cypher, or GQL compatibility. The project has its own Query Language.
- No distributed sharding, consensus, automatic failover, or multi-node multi-writer today (static single-process multi-database mode supports up to 32 private catalogs, each with its own listener/config).
- Memory governance covers many critical owners but is **not a hard cap on total process RSS**; some temporary collections, socket/TLS buffers, and client buffers may still sit outside the parent pool.
- Conservative defaults: Raw page codec, exact vector oracle, point-filter off by default, advanced persistent indexes require explicit build/activate, and offline learned-sparse models are off by default.
- Physical media, real-model quality/tail latency, performance SLAs, and long-term stability still require independent verification. See [`docs/PERFORMANCE.md`](docs/PERFORMANCE.md) and `performance-reports/`.

---

## Quick start

Requirements: Linux and Rust **1.98.1** (pinned in `rust-toolchain.toml` and checked in CI by `./scripts/check-rust-toolchain.sh`). Use a dedicated persistent volume for durable tests and production data—not `/tmp`.

### 1. Build and start a local instance

```bash
cargo build --release

# Local evaluation only: production must use TLS/mTLS, private permission-restricted key files, and a dedicated system user
COGNIVIUM_API_KEYS='demo-key=tenant-a' \
  cargo run --release --bin cogniviumd -- serve --data-dir ./data --listen 127.0.0.1:8080
```

Health checks:

```bash
curl http://127.0.0.1:8080/health/live
curl http://127.0.0.1:8080/health/ready
```

For least-privilege production deployments, prefer a non-symlink private file with mode `0400` or `0600`:

```bash
cogniviumd serve \
  --data-dir /srv/cognivium/data \
  --api-keys-file /run/secrets/cognivium-api-keys \
  --api-keys-reload-interval-ms 1000
```

### 2. Ingest an observation and query

```bash
curl -X POST http://127.0.0.1:8080/v1/knowledge/external-observations \
  -H 'content-type: application/json' -H 'authorization: Bearer demo-key' \
  -H 'idempotency-key: example-001' \
  -d '{
    "subject":"entity:server-1",
    "predicate":"status",
    "object":{"type":"string","value":"degraded"},
    "valid_from":0,
    "valid_to":null,
    "confidence":0.98,
    "evidence":{"artifact_uri":"urn:log:incident-42","content_hash":"sha256:abc","locator":"line:17","trust":0.95},
    "embedding":[0.8,0.2,0.1],
    "text":"server-1 degraded because disk pressure"
  }'

curl -X POST http://127.0.0.1:8080/v1/retrieval/graph-rag \
  -H 'content-type: application/json' -H 'authorization: Bearer demo-key' \
  -d '{"query":"disk pressure","query_vector":[0.8,0.2,0.1],"max_hops":2,"max_candidates":50,"max_evidence":20}'
```

### 3. Verify, checkpoint, and back up

```bash
cargo run --release --bin cogniviumd -- verify --data-dir ./data
cargo run --release --bin cogniviumd -- checkpoint --data-dir ./data
cargo run --release --bin cogniviumd -- backup --data-dir ./data --output ./backups/snapshot-1
cargo run --release --bin cogniviumd -- verify-backup --directory ./backups/snapshot-1
```

`verify-backup` only inspects the manifest and files read-only without opening the database; a restore drill should still run normal `verify` and business checks in a fresh recovery directory. See [`docs/OPERATIONS.md`](docs/OPERATIONS.md) for full commands and configuration.

### 4. Use MCP over stdio

```bash
cargo build --release --locked --bin cognivium-mcp
export COGNIVIUM_API_TOKEN='replace-with-a-scoped-token'

./target/release/cognivium-mcp \
  --base-url http://127.0.0.1:8080 \
  --allow-insecure-loopback
```

All default tools are read-only. Write, governance, and Retention management tools must be enabled through an explicit `--tools` allowlist; write operations require a stable caller-generated `idempotency_key` according to their contracts (some read-only management tools do not accept idempotency keys). In production use HTTPS and explicit CA/mTLS material, and do not pass `--allow-insecure-loopback`. See [`docs/MCP_SERVER.md`](docs/MCP_SERVER.md).

### 5. Container evaluation

```bash
# Local container evaluation (see compose.yaml)
COGNIVIUM_API_KEYS='demo-key=tenant-a' docker compose up --build
```

The public repository provides a single binary, a non-root container image ([`Dockerfile`](Dockerfile)), and [`compose.yaml`](compose.yaml) for local evaluation. Production deployments still need TLS/mTLS, key files, and an independent data directory configured per [`docs/OPERATIONS.md`](docs/OPERATIONS.md).

---

## Documentation map

| Document | Contents |
|---|---|
| [`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md) | Historical requirements-tracking snapshot in this public repository; per-item completion levels, open gates, and verification records (latest status lives in the development repository) |
| [`CHANGELOG.md`](CHANGELOG.md) | Historical status, verification, and release-tracking log preserved from the original README |
| [`docs/ASSESSMENT.md`](docs/ASSESSMENT.md) | Historical Preview acceptance-boundary and incomplete-items assessment snapshot in this public repository |
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) / [`docs/DESIGN.md`](docs/DESIGN.md) | Architecture, invariants, component boundaries, and ports-and-adapters rules |
| [`docs/OPERATIONS.md`](docs/OPERATIONS.md) | Start/stop, key/certificate/policy files, recovery, replication, and operational limits |
| [`docs/TESTING.md`](docs/TESTING.md) | Test tiers, gate commands, cross-architecture and performance/fault verification rules |
| [`docs/MCP_SERVER.md`](docs/MCP_SERVER.md) | MCP tools, resources, TLS/mTLS, and private approval flows |
| [`sdk/README.md`](sdk/README.md) | Five-language SDK guide, TLS fields, and protocol contracts |
| [`docs/openapi.yaml`](docs/openapi.yaml) | HTTP/JSON v1 OpenAPI description |
| [`proto/cognivium/query/v1/query.proto`](proto/cognivium/query/v1/query.proto) | gRPC streaming query contract |
| [`docs/adr/`](docs/adr/) | Architecture decision records and design rationale (1,058 in the development repository; a subset is retained here) |

The development repository also contains `docs/SQL_AND_ORDINARY_OPERATIONS.md`, `docs/PRODUCTION_COMPLETION_PLAN.md`, and `proposal/`; these documents are not part of the public source export.

---

## Roadmap (directional, not a commitment)

The directions below are based on the repository's current state and on the development repository's requirements traceability matrix and design documents under `proposal/`. Priorities and timing may change. **The existence of a design document or branch does not mean a capability has been delivered.**

### Near term: close the hard gates from Production Preview to GA

- Complete 30-pair **physical HDD** certification for cold/warm reads, writes, maintenance, and mixed workloads, keeping Raw/exact/compatible defaults until gates pass.
- Complete **native ARM64** runtime, performance, cross-architecture interchange, and failure evidence for each component.
- Complete **24h / 7d / 30d soak**, real power-loss/ENOSPC/hardware fault matrices, and an independent security audit.
- Finish the **encrypted replication and Retention lifecycle** (complete retained inventory, retention/ack/reclaim, external backup proof, KMS operational boundaries).
- Bring Engine State and remaining owners under the shared parent memory budget; advance complete typed columnar projection and full JSON-LD/RDF standards coverage.
- On development branches, continue optimizing cold reads, first time buckets, exact fallback, SQL/analytics pushdown, and mixed-workload tail latency (related implementation and dedicated records live in the development repository and are not part of this public source export; no blanket end-to-end speedup claim is made).

### Mid term: retrieval and graph analytics efficiency

- Prototype and gate the layered hybrid indexing and statistics acceleration design in `proposal/` (**KG-PathBWT**: path indexing, materialized statistics, dynamic updates, and query routing) for large-scale knowledge graphs.
- Explore proposal directions such as multi-vector fields, multimodal extensions, and fused graph–vector storage. Any candidate optimization must pass correctness oracles, resource conservation, physical-media gates, and dual-architecture gates before becoming a default.
- On development branches, continue refining ordinary-database analytics, named graphs, native embedding/session APIs, and controlled read-only SQL as directional work (not part of this public source export).

### Long term: ecosystem and multi-node capabilities

- Distributed sharding, consensus, automatic failover, and online multi-writer replication are **not delivered today** and need separate design and certification; current replication and replica management are explicit, operator-managed workflows.
- Expand complete typed API/management API coverage in SDKs, cross-version compatibility matrices, package signing/SBOM, and supply-chain verification.
- Grow examples, deployment templates, multilingual documentation, and community integrations. Real-world deployment feedback and verification data are welcome.

---

## Contributing and support

CogniviumDB is still in preview; real-world trial feedback, cross-platform verification, and high-quality contributions are all valuable.

- **Try it and report issues**: file reproducible issues with the commit, OS/architecture, commands and config, expected vs. actual behavior, and a minimal reproducer. Do not include real secrets or customer data.
- **Contribute code or docs**: read [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`AGENTS.md`](AGENTS.md) first. Changes to storage formats, APIs, authorization, or time semantics require an ADR, compatibility notes, and recovery tests; run the relevant gates and `./scripts/verify.sh` before submitting.
- **Performance changes**: include a correctness diff, data scale, latency quantiles, and hardware/media details. Shared-host or virtual-disk results must not be presented as physical-HDD or native-ARM64 conclusions.
- **Help close Partial items**: pick an open gate or Partial item from [`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md). Documentation, examples, translations, SDK tests, and physical HDD / ARM64 / long-soak verification are all welcome.
- **Security disclosure**: do not disclose vulnerabilities in public issues. Follow [`SECURITY.md`](SECURITY.md) and report reproduction steps, affected versions, and suggested fixes privately through GitHub Security Advisories.
- **Support the project**: if it helps your agent/RAG or auditable knowledge-base work, star the repository, share it with colleagues, run verification on real hardware, or open issues and design discussions to help close the Preview gates one by one.

---

## License

Licensed under the [Apache License 2.0](LICENSE).
