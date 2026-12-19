# CogniviumDB · 知维数据库

<div align="center">

**The evidence-first knowledge database for agents**  
**Verifiable Memory and Evolving Knowledge for Agents**

[![Star on GitHub](https://img.shields.io/github/stars/doiito/CogniviumDB?style=flat)](https://github.com/doiito/CogniviumDB)
[![Rust](https://img.shields.io/badge/Rust-1.98.1-orange.svg)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Status](https://img.shields.io/badge/status-Production%20Preview-yellow.svg)](docs/REQUIREMENTS_TRACEABILITY.md)
[![API](https://img.shields.io/badge/API-HTTP%2FJSON%20%2B%20gRPC-green.svg)](docs/openapi.yaml)
[![MCP](https://img.shields.io/badge/MCP-stdio-purple.svg)](docs/MCP_SERVER.md)

[**简体中文**](README.md) · [**English**](README.en.md) · [**日本語**](README.ja.md) · [**Changelog**](CHANGELOG.md)

</div>

---

> **Production Preview (not yet GA)**: The project is under active development. Some capabilities are complete and covered by dedicated verification, while others remain Partial or have open release gates. Do not treat this project as a GA-certified production system.  
> **Repository note**: This public GitHub repository is a source delivery exported from development version `dd66054b` and contains the database, server, SDKs, protocols, and build dependencies. The full test suite, benchmark data, and design archives remain in the development repository. Repository-scale and test figures below come from the development repository; documentation, tests, and design archives in this public repository may correspond to their own historical versions.

---

## 🌟 What Is CogniviumDB?

**CogniviumDB (知维数据库, “Zhīwéi Database”)** is a runtime-neutral, agent-framework-neutral **Agent Knowledge Database (AKDB)**.

It places entities, atomic facts (Claims), Evidence, Provenance, bitemporal state (valid time + system time), Agent Memory, and retrieval traces in **one monotonic commit sequence**, giving agents, RAG platforms, and enterprise knowledge bases a recoverable, auditable, and reproducible way to read and write knowledge.

> **“We don't just give agents a vector store. We give them a long-term memory and knowledge foundation that is verifiable, traceable, and able to evolve.”**

### Why does it exist?

Today's agents do not lack one-off retrieval results. They lack memory that stays trustworthy over long-running work.

An operations agent concludes yesterday from incident logs that a server is under disk pressure; today's metrics show it has recovered. A research agent accepts a paper's finding last week, then encounters an experiment that refutes it this week. If everything is reduced to embedding chunks, graph edges, or chat history, it becomes hard to answer:

- **Where did this conclusion come from**—which source text, byte range, page, or timecode supports it?
- **When was it true**, and **when** did the system record it?
- When new evidence conflicts with old conclusions, which one is superseded, which is revoked, and which still awaits verification?
- After a model upgrade, source update, or rule change, which knowledge must be recomputed?
- Can graph, full-text, vector, temporal, and authorization constraints be queried together against the **same snapshot**?

CogniviumDB's answer: **model knowledge as Claims backed by Evidence, record every change in a recoverable commit sequence, and re-check every retrieval path against authoritative state.** It does not think for the agent; it makes the agent's memory traceable to evidence, ordered in time, recoverable, and able to evolve with new evidence.

---

## 🧭 The Story Behind the Name

| Name | Meaning |
|---|---|
| **Cogni** | Evokes **Cognition / Context**—where an agent perceives the world and forms judgments |
| **vium** | Evokes knowledge that **continuously evolves across time, versions, models, and agents**, rather than a static record written once |
| **知维 (Zhīwéi)** | Knowledge is not a flat row: it is defined by multiple **dimensions**—semantic, temporal, evidential, and representational. “知维” means the dimensions of knowledge |
| **Database** | Not a prompt template or a temporary cache, but a database with transactions, recovery, backup, authorization, audit, and long-term evolution |

**Brand slogan:**

> **CogniviumDB — Verifiable Memory and Evolving Knowledge for Agents.**  
> **为 Agent 提供可验证记忆与可演化知识。**

It is not a general-purpose vector database, nor a full OLTP/OLAP SQL database. It defines and focuses on a new product category: the **Agent Knowledge Database (AKDB)**.

### How it differs from adjacent systems

| Category | Problem it usually solves | What makes CogniviumDB different |
|---|---|---|
| Vector databases | Semantic similarity recall | Vectors are derived representations, not ground truth; results must be re-checked against Claims and Evidence |
| Graph databases | Relationships, traversal, pattern matching | Adds evidence, bitemporality, agent memory, hybrid retrieval, and knowledge evolution on top of relationships |
| RDF / triple stores | Open semantics and ontologies | Uses a two-layer model of canonical semantics plus typed, high-performance projections |
| Full-text search engines | Terms, phrases, ranking | Full-text candidates share the same query budget and snapshot with graph, vector, time, and authorization |
| Agent Memory products | Conversation and long-term memory | Adds transactions, provenance, conflicts, versions, query interfaces, and database operations |
| Agents / Agent OS | Tasks, models, prompts, skills, tools, and workflow runtime | CogniviumDB only owns knowledge, memory, evidence, and queries—not orchestration; `cognivium-mcp` is an optional adapter |

---

## 🎯 Positioning and Design Goals

**Positioning:** A general-purpose knowledge database for agents that can be embedded in Rust applications or run as a single-node service. It serves Agent OS projects, single-agent applications, RAG platforms, enterprise knowledge bases, and business systems that need long-lived, auditable memory. The core database **is not an agent and not an Agent OS**; it does not run LLM inference, OCR/ASR, workflow scheduling, or tool execution.

The following first-principles goals guide feature evolution and release gates:

| Goal | Meaning |
|---|---|
| **Correctness** | Acknowledged commits are not lost; query results are bound to knowledge, index, model, and policy versions |
| **Unity** | Graph, full-text, vector, temporal, provenance, and authorization share canonical IDs and `commit_seq` |
| **Explainability** | Every returned fact can be traced back to evidence, provenance, time, and conflict records |
| **Evolvability** | Supports proposal, verification, conflict, supersession, expiry, revocation, recomputation, and history tracking |
| **Budgeted latency** | Retrieval and GraphRAG run under candidate, I/O, memory, and deadline budgets; advanced indexes stay conservative by default |
| **Beyond memory and continuous writes** | Designed for a single knowledge space larger than RAM; incremental writes and background maintenance do not block queries |
| **Security and operability** | Multi-tenancy, permissions and field/object policy, audit, encryption, backup, restore drills, and read-only replicas |

> These are engineering directions, not a claim that every item has reached production certification. See “Current status” below for completion levels, verification evidence, and open gates.

---

## ✨ Key Highlights

### 1. Evidence-first: facts are traceable Claims, not strings
External observations enter as `ExternalObservation` and become Claims after review/promotion. The model supports supersession, revocation, batch transitions, structured Contradiction relations (support/refute Evidence), and resolution records. Observations without locatable evidence or required constraints never enter the Verified current view.

### 2. One monotonic commit sequence for knowledge, memory, audit, and CDC
Knowledge, resources, Agent Memory, audit events, Outbox/CDC, and execution receipts share the monotonic `commit_seq`. Segmented WAL, columnar MVCC, checkpoints, backups, recovery packs, and read-only replica seeding enable both incremental consumption and consistent recovery and verification.

### 3. Bitemporal state and historical snapshots
Valid time (when a fact is true) is distinct from system time (when it was recorded). Current views, historical views, and fixed-commit snapshots preserve not only what is true now, but also why an earlier decision was made.

### 4. Unified governance for multi-channel retrieval and graph analytics
Full-text (eager/paged BM25), vector (exact oracle/ANN/quantized reranking), learned sparse, Claim graphs, graph analytics (PageRank/PPR, WCC, communities, centrality, similarity), scalar/range and temporal statistics, and RRF fusion share tenant, authorization, snapshot, and resource budgets. Persistent indexes are rebuildable derivatives with exact/authoritative fallback paths kept by default.

### 5. GraphRAG and answer verification: evidence first, conclusions second
Graph traversal, evidence constraints, and `verify-answer` work together. Missing evidence, conflicting facts, and degraded results are reported structurally instead of packaging the top similarity hits as facts.

### 6. Agent Memory and the semantic layer
Supports Working / Episodic / Procedural / Reflective memory, TTL, event time, provenance, versions and tombstones, feedback, review, and consolidation. The semantic layer provides tenant Context, Shape/Ontology, ProjectionSet, and JSON-LD / N-Quads export (full standards coverage remains Partial).

### 7. Built for real operations: security, governance, and deployment
Built-in tenant isolation, policy and field/object controls, TLS 1.3/mTLS, SPIFFE, OIDC, signed capability tokens, audit and query tracing, plus encryption and Retention capabilities (some still Partial). Ships the single `cogniviumd` binary, a non-root container image, Compose configuration, a systemd unit, Rust/Go/Java/Python/TypeScript SDKs, a C ABI, `cognivium-mcp`, and gRPC streaming queries.

### 8. Strict engineering constraints
`unsafe_code = "forbid"`, at most 3,000 lines per file, ports-and-adapters boundaries, and the engine as the sole composition root. Changes to storage formats, APIs, authorization, or time semantics require an ADR and recovery tests. The public repository retains a subset of ADRs; the full design archive lives in the development repository.

---

## 🏗️ Architecture at a Glance

| Layer | Key components | Responsibility |
|---|---|---|
| **Knowledge semantics** | Claim / Evidence / Provenance / Contradiction / bitemporality / Agent Memory / JSON-LD | Defines what counts as a fact, how it evolves, and how it is explained |
| **Storage kernel** | Segmented WAL, Columnar MVCC, Delta Runs, Manifest, Checkpoint, Backup, Replica Seed, encrypted instances | Persistence, recovery, snapshots, space reclamation, and replica management |
| **Retrieval and graphs** | BM25, exact and ANN vector search, quantization and reranking, learned sparse, CSR/CSC Claim graph, graph analytics, GraphRAG | Multi-channel candidate recall and re-validation under shared budgets, authorization, and snapshots |
| **Interfaces and tooling** | HTTP/JSON v1 ([`docs/openapi.yaml`](docs/openapi.yaml)), gRPC `QueryService.StreamPages`, `cognivium-mcp`, five SDKs, embedded API, and C ABI | Consistent contracts for agents, applications, and services |
| **Governance and observability** | Tenancy and policy, TLS/mTLS/OIDC, audit, `/metrics`, retained-memory parent pool, I/O governor | Makes real deployments manageable, controllable, and observable |

Core invariants:

1. Before a client receives a strict success response, the complete transaction frame has been written and synced to stable media.
2. Only WAL frames with valid checksums and a commit marker are visible; a partial tail frame is safely ignored, while mid-log corruption fails startup.
3. Tenant identity comes from authenticated context, never from the request body; cross-tenant objects never enter candidate sets.
4. Every returned fact is linked to at least one locatable Evidence; vector similarity and text hits only handle recall.
5. Indexes are derivatives of WAL state and can be discarded and rebuilt from scratch; tombstones, TTLs, and consumer cursors are re-checked against authoritative state.

---

## 📊 Current Status

**Current stage: Production Preview—not GA and not a turnkey certified production release.**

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

### Performance and test evidence archive

- The complete performance reports and test evidence (`docs/performance-reports/` and `docs/evidence/`) are packaged as [`docs/performance-reports-and-evidence.tar.gz`](docs/performance-reports-and-evidence.tar.gz) (about 9.5 MB, 570 files).
- Extract it from the repository root to restore the original directories: `tar -xzf docs/performance-reports-and-evidence.tar.gz`.
- The archive contains raw performance samples, failure/recovery records, and dedicated verification evidence from the development repository as of the packaging date. Read the numbers together with each report's environment and scope; they do not mean every capability has passed production certification.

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
- Physical media, real-model quality/tail latency, performance SLAs, and long-term stability still require independent verification. See [`docs/PERFORMANCE.md`](docs/PERFORMANCE.md), the [performance and test evidence archive](docs/performance-reports-and-evidence.tar.gz), and [`performance-reports/`](performance-reports/).

---

## 🚀 Quick Start

Requirements: Linux and Rust **1.98.1** (pinned in [`rust-toolchain.toml`](rust-toolchain.toml) and checked in CI by `./scripts/check-rust-toolchain.sh`). Use a dedicated persistent volume for durable tests and production data—not `/tmp`.

### 1. Build and start a local instance

```bash
git clone https://github.com/doiito/CogniviumDB.git
cd CogniviumDB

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

For least-privilege production deployments, prefer a non-symlink private file with mode `0400` or `0600`; for production builds you can use `cargo build --locked --profile production --bin cogniviumd`:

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

The public repository provides a single binary, a non-root container image ([`Dockerfile`](Dockerfile)), [`compose.yaml`](compose.yaml), and a systemd unit ([`deploy/cogniviumdb.service`](deploy/cogniviumdb.service)) for local evaluation. Production deployments still need TLS/mTLS, key files, and an independent data directory configured per [`docs/OPERATIONS.md`](docs/OPERATIONS.md).

---

## 🗺️ Roadmap (directional, not a commitment)

The directions below are based on the repository's current state and on the development repository's requirements traceability matrix and design documents under `proposal/`. Priorities and timing may change. **The existence of a design document or branch does not mean a capability has been delivered.**

### Near term: close the hard gates from Production Preview to GA

- Complete 30-pair **physical HDD** certification for cold/warm reads, writes, maintenance, and mixed workloads, keeping Raw/exact/compatible defaults until gates pass.
- Complete **native ARM64** runtime, performance, cross-architecture interchange, and failure evidence for each component.
- Complete **24h / 7d / 30d soak**, real power-loss/ENOSPC/hardware fault matrices, and an independent security audit.
- Finish the **encrypted replication and Retention lifecycle** (complete retained inventory, retention/ack/reclaim, external backup proof, KMS operational boundaries).
- Bring Engine State and remaining owners under the shared parent memory budget; advance complete typed columnar projection and full JSON-LD/RDF standards coverage.
- On development branches, continue optimizing cold reads, first time buckets, exact fallback, SQL/analytics pushdown, and mixed-workload tail latency (related implementation and dedicated records live in the development repository and are not part of this public source export; no blanket end-to-end speedup claim is made).

### Mid term: retrieval, graph analytics, and knowledge evolution efficiency

- Prototype and gate the layered hybrid indexing and statistics acceleration design in the development repository's `proposal/` (**KG-PathBWT**: path indexing, materialized statistics, dynamic updates, and query routing) for large-scale knowledge graphs.
- Explore proposal directions such as multi-vector fields, multimodal extensions, and fused graph–vector storage. Any candidate optimization must pass correctness oracles, resource conservation, physical-media gates, and dual-architecture gates before becoming a default.
- On development branches, continue refining ordinary-database analytics, named graphs, native embedding/session APIs, and controlled read-only SQL as directional work (not part of this public source export).

### Long term: ecosystem and multi-node capabilities

- Distributed sharding, consensus, automatic failover, and online multi-writer replication are **not delivered today** and need separate design and certification; current replication and replica management are explicit, operator-managed workflows.
- Expand complete typed API/management API coverage in SDKs, cross-version compatibility matrices, package signing/SBOM, and supply-chain verification.
- Grow examples, deployment templates, multilingual documentation, and community integrations. Real-world deployment feedback and verification data are welcome.

---

## 📚 Documentation

| Document | Contents |
|---|---|
| [`CHANGELOG.md`](CHANGELOG.md) | Historical status, verification, and release-tracking log preserved from the original README |
| [`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md) | Historical requirements-tracking snapshot in this public repository; latest status lives in the development repository |
| [`docs/ASSESSMENT.md`](docs/ASSESSMENT.md) | Historical Preview acceptance-boundary and incomplete-items assessment snapshot in this public repository |
| [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) / [`docs/DESIGN.md`](docs/DESIGN.md) | Architecture, invariants, component boundaries, and ports-and-adapters rules |
| [`docs/OPERATIONS.md`](docs/OPERATIONS.md) | Start/stop, key/certificate/policy files, recovery, replication, and operational limits |
| [`docs/TESTING.md`](docs/TESTING.md) | Test tiers, gate commands, cross-architecture and performance/fault verification rules |
| [`docs/MCP_SERVER.md`](docs/MCP_SERVER.md) | MCP tools, resources, TLS/mTLS, and private approval flows |
| [`sdk/README.md`](sdk/README.md) | Five-language SDK guide, TLS fields, and protocol contracts |
| [`docs/performance-reports-and-evidence.tar.gz`](docs/performance-reports-and-evidence.tar.gz) | Performance and test evidence archive (gzip; extract to inspect `docs/performance-reports/` and `docs/evidence/`) |
| [`docs/openapi.yaml`](docs/openapi.yaml) | HTTP/JSON v1 OpenAPI description |
| [`proto/cognivium/query/v1/query.proto`](proto/cognivium/query/v1/query.proto) | gRPC streaming query contract |
| [`docs/adr/`](docs/adr/) | Architecture decision records and design rationale (1,058 in the development repository; a subset is retained here) |

The development repository also contains `docs/SQL_AND_ORDINARY_OPERATIONS.md`, `docs/PRODUCTION_COMPLETION_PLAN.md`, and `proposal/`; these documents are not part of the public source export.

---

## 🤝 Contributing and Support

CogniviumDB is still in preview; real-world trial feedback, cross-platform verification, and high-quality contributions are all valuable.

- **Try it and report issues**: file reproducible issues with the commit, OS/architecture, commands and config, expected vs. actual behavior, and a minimal reproducer. Do not include real secrets or customer data.
- **Contribute code or docs**: read [`CONTRIBUTING.md`](CONTRIBUTING.md) and [`AGENTS.md`](AGENTS.md) first. Changes to storage formats, APIs, authorization, or time semantics require an ADR, compatibility notes, and recovery tests; run the relevant gates and `./scripts/verify.sh` before submitting.
- **Performance changes**: include a correctness diff, data scale, latency quantiles, and hardware/media details. Shared-host or virtual-disk results must not be presented as physical-HDD or native-ARM64 conclusions.
- **Help close Partial items**: pick an open gate or Partial item from [`docs/REQUIREMENTS_TRACEABILITY.md`](docs/REQUIREMENTS_TRACEABILITY.md). Documentation, examples, translations, SDK tests, and physical HDD / ARM64 / long-soak verification are all welcome.
- **Security disclosure**: do not disclose vulnerabilities in public issues. Follow [`SECURITY.md`](SECURITY.md) and report reproduction steps, affected versions, and suggested fixes privately through GitHub Security Advisories.
- **Support the project**: if it helps your agent/RAG or auditable knowledge-base work, star the repository, share it with colleagues, run verification on real hardware, or open issues and design discussions to help close the Preview gates one by one.

---

## 📄 License

Licensed under the [Apache License 2.0](LICENSE).
