# CogniviumDB · 知维数据库

<div align="center">

**The evidence-first knowledge database for agents**\
**Verifiable Memory and Evolving Knowledge for Agents**

[![Star on GitHub](https://img.shields.io/github/stars/doiito/CogniviumDB?style=flat)](https://github.com/doiito/CogniviumDB)
[![Rust](https://img.shields.io/badge/Rust-1.98.1-orange.svg)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
![Status](https://img.shields.io/badge/status-Production%20Preview-yellow.svg)
![API](https://img.shields.io/badge/API-HTTP%2FJSON%20%2B%20gRPC-green.svg)
![MCP](https://img.shields.io/badge/MCP-stdio-purple.svg)

[**English**](README.md) · [**简体中文**](README.zh-CN.md) · [**日本語**](README.ja.md) · [**Changelog**](CHANGELOG.md)

![CogniviumDB, an evidence-first knowledge database for agents](assets/CogniviumDB.png)

</div>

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

> **CogniviumDB — Verifiable Memory and Evolving Knowledge for Agents.**\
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
| **Interfaces and tooling** | HTTP/JSON v1, gRPC `QueryService.StreamPages`, `cognivium-mcp`, five SDKs, embedded API, and C ABI | Consistent contracts for agents, applications, and services |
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

The table summarizes the capabilities and limits of the public version.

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

### Verification and scale snapshot (2026-12-21)

- Development batch verification (2026-12-21) recorded default workspace **7102 passed / 194 ignored**, all features **7432 passed / 209 ignored**, with zero failures in both. Physical-media, scale and long-running evidence have separate gates.
- The CI workflow defines x86-64 and native ARM64 quality jobs plus cross-architecture interchange checks for backups, graph artifacts, and scrub artifacts. Per-domain native ARM64 runtime, performance, and media certification are still tracked item by item in the traceability matrix.

### Performance and test records

[Download the sanitized performance reports and test records](docs/performance-reports-and-evidence.tar.gz). Extract the archive to inspect JSON and CSV metrics under `docs/performance-reports/` and `docs/evidence/`. Local paths, original text and identities are withheld. Historical hashes refer to the original inputs and cannot validate the sanitized files.

### Major open gates

- 30-pair certification on **physical HDDs** for cold/warm reads, writes, maintenance, and mixed workloads (many current measurements come from persistent virtual disks or shared hosts and must not be extrapolated).
- **Native ARM64** runtime, performance, cross-architecture interchange, and failure evidence across all components.
- **24h / 7d / 30d soak**, real power loss, device write-back failure/ENOSPC, and hardware fault matrices.
- Bringing complete Engine State and remaining memory owners into the parent budget; controlled cgroup/RSS over-memory evidence.
- Complete typed columnar projection, full JSON-LD/RDF standards coverage, and mandatory object-policy consumption across all entry points.
- Full encrypted-replication inventory/retention/ack/reclaim, full Retention lifecycle, external backup proofs, and KMS operational boundaries.
- Independent security audit/penetration testing, supply-chain SBOM/signing, release certification, and external immutable audit/WORM.

### Known boundaries and non-goals

- The project provides its native Query Language and an optional DataFusion-based read-only SQL interface with governed snapshots, explicit budgets, structured filters and retrieval pushdown. See the SDK guide for supported operations.
- No distributed sharding, consensus, automatic failover, or multi-node multi-writer today (static single-process multi-database mode supports up to 32 private catalogs, each with its own listener/config).
- Memory governance covers many critical owners but is **not a hard cap on total process RSS**; some temporary collections, socket/TLS buffers, and client buffers may still sit outside the parent pool.
- Conservative defaults: Raw page codec, exact vector oracle, point-filter off by default, advanced persistent indexes require explicit build/activate, and offline learned-sparse models are off by default.
- Physical media, model quality, tail latency, performance SLAs and long-term stability still require independent verification.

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

`verify-backup` only inspects the manifest and files read-only without opening the database; a restore drill should still run normal `verify` and business checks in a fresh recovery directory.

### 4. Use MCP over stdio

```bash
cargo build --release --locked --bin cognivium-mcp
export COGNIVIUM_API_TOKEN='replace-with-a-scoped-token'

./target/release/cognivium-mcp \
  --base-url http://127.0.0.1:8080 \
  --allow-insecure-loopback
```

All default tools are read-only. Write, governance, and Retention management tools must be enabled through an explicit `--tools` allowlist; write operations require a stable caller-generated `idempotency_key` according to their contracts (some read-only management tools do not accept idempotency keys). In production use HTTPS and explicit CA/mTLS material, and do not pass `--allow-insecure-loopback`.

### Optional read-only SQL build

The default release binary and public Docker images use the native query engine. For SQL, enable the `sql` feature with the repository's pinned GCC 14.2.0 and Rust 1.98.1 toolchain.

```bash
cargo build --locked --profile production --features sql --bin cogniviumd
```

SQL-enabled servers provide `POST /v1/query/sql` and gRPC `SqlService.Execute`. Submit the SQL statement, `max_rows`, `max_scan_rows` and `deadline_ms` using the existing authorized request context. See the [five-language SDK guide](sdk/README.md) and [SQL gRPC contract](proto/cognivium/query/v1/sql.proto).

### 5. Run with Docker

[GitHub Releases](https://github.com/doiito/CogniviumDB/releases) provides Linux x64 and ARM64 archives and `SHA256SUMS`. Download both archives and verify them with `sha256sum -c SHA256SUMS`. Docker selects the host architecture automatically. This example uses Docker Engine on Linux, OpenSSL, curl and a free port 8080.

```bash
export COGNIVIUM_TOKEN="$(openssl rand -hex 32)"
export COGNIVIUM_API_KEYS="${COGNIVIUM_TOKEN}=tenant-a"
image=ghcr.io/doiito/cogniviumdb:preview
docker pull "$image"
docker run -d --name cogniviumdb --network host \
  --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  --tmpfs /tmp:size=64m,mode=1777 \
  -e COGNIVIUM_API_KEYS \
  --mount type=volume,source=cognivium-data,target=/var/lib/cognivium \
  "$image"
curl --fail --retry 10 --retry-connrefused --retry-delay 1 http://localhost:8080/health/ready
```

Once ready, use `-H "Authorization: Bearer $COGNIVIUM_TOKEN"` in the ingestion and retrieval examples above. Check startup with `docker logs cogniviumdb`. Run `docker stop cogniviumdb && docker rm cogniviumdb` to remove the container. Reuse the `cognivium-data` volume and the same key on the next run.

For an independent [Compose deployment](compose.yaml), keep the key environment variables and run `docker compose up -d` from the repository root. Stop it with `docker compose down`. Run one example at a time because both use the same port. Compose tracks the `preview` tag. Pin a version or digest for deployment.

The [image](Dockerfile) runs as UID 10001. Host networking keeps the default listener on loopback. For remote clients or bridge networking, mount TLS configuration and certificates, then set `COGNIVIUM_TLS_CONFIG_FILE` and `COGNIVIUM_LISTEN`. In production, replace inline keys with a read-only `COGNIVIUM_API_KEYS_FILE` and give each instance a private volume.

---

## 🔌 Integration examples

Run the [Codex, OpenCode, DeepSeek Harness, Dify, and n8n examples](integrations/README.md) against a disposable database. Add a released `cogniviumd` binary to `PATH`, use Python 3.11+, and keep port 18432 free. From the repository root:

The x64 GNU binaries in `v0.1.0-preview.2` and `v0.1.0-preview.3` require glibc 2.39. The updated x64 release workflow checks compatibility with glibc 2.34 before publishing. ARM64 and external model libraries have separate runtime requirements. The Docker image includes the server’s runtime libraries.

```bash
mkdir -p target/integration-demo
export TMPDIR="$PWD/target/integration-demo"
python3 -B integrations/demo.py --check
python3 -B integrations/demo.py
```

In a second terminal, run the `. …/env.sh` command printed by the launcher. Run `python3 -B integrations/codex/check.py` or `python3 -B integrations/opencode/check.py` to verify the real client's tool calls. For Dify, import [`search.yml`](integrations/dify/search.yml); for n8n, import [`search.json`](integrations/n8n/search.json), configure the generated reader credential, and execute the workflow. `aurora` and `comet` each return one development note; `nebula` returns an empty array. Every request carries explicit retrieval budgets. Only the launcher holds the writer credential. See the integration guide for prerequisites, isolated execution, negative checks, and cleanup. Automated checks need no external model; interactive agent conversations require your model configuration.

For **DeepSeek Harness**, use Node 24.22.3 and `@deepseek-ai/dsh@0.3.0-rc.4`, then run `python3 -B integrations/deepseek-harness/check.py` in that second terminal. The [Harness guide](integrations/README.md#deepseek-harness) includes installation and the `dsh web` command using the generated MCP patch. The real Harness tool pipeline is tested without an external model.

Successful full CI on `main` automatically publishes both Linux architectures and a public GHCR image, then updates the `preview` tag. Stable releases remain version-tag driven.

---

## 🗺️ Roadmap (directional, not a commitment)

The directions below are based on the repository's current state and on the development repository's requirements traceability matrix and design documents under `proposal/`. Priorities and timing may change. **The existence of a design document or branch does not mean a capability has been delivered.**

### Near term: close the hard gates from Production Preview to GA

- Complete 30-pair **physical HDD** certification for cold/warm reads, writes, maintenance, and mixed workloads, keeping Raw/exact/compatible defaults until gates pass.
- Complete **native ARM64** runtime, performance, cross-architecture interchange, and failure evidence for each component.
- Complete **24h / 7d / 30d soak**, real power-loss/ENOSPC/hardware fault matrices, and an independent security audit.
- Finish the **encrypted replication and Retention lifecycle** (complete retained inventory, retention/ack/reclaim, external backup proof, KMS operational boundaries).
- Bring Engine State and remaining owners under the shared parent memory budget; advance complete typed columnar projection and full JSON-LD/RDF standards coverage.
- Continue optimizing cold reads, first time buckets, exact fallback, SQL and analytics pushdown, and mixed-workload tail latency. Expand physical-media and scale validation.

### Mid term: retrieval, graph analytics, and knowledge evolution efficiency

- Prototype and gate the layered hybrid indexing and statistics acceleration design in the development repository's `proposal/` (**KG-PathBWT**: path indexing, materialized statistics, dynamic updates, and query routing) for large-scale knowledge graphs.
- Explore proposal directions such as multi-vector fields, multimodal extensions, and fused graph–vector storage. Any candidate optimization must pass correctness oracles, resource conservation, physical-media gates, and dual-architecture gates before becoming a default.
- Continue validating ordinary database analytics, named graphs, native embedding and session APIs, and Chinese dense, sparse and full-text hybrid retrieval in the public implementation.

### Long term: ecosystem and multi-node capabilities

- Distributed sharding, consensus, automatic failover, and online multi-writer replication are **not delivered today** and need separate design and certification; current replication and replica management are explicit, operator-managed workflows.
- Expand complete typed API/management API coverage in SDKs, cross-version compatibility matrices, package signing/SBOM, and supply-chain verification.
- Grow examples, deployment templates, multilingual documentation, and community integrations. Real-world deployment feedback and verification data are welcome.

---

## 📚 Documentation

| Document | Contents |
|---|---|
| [Architecture overview](docs/wiki/ARCHITECTURE_OVERVIEW.en.md) | Repository Wiki covering layers, data model, and read/write paths |
| [Integration examples](integrations/README.md) | Configure, run, and verify Codex, OpenCode, Dify, and n8n |
| [`CHANGELOG.md`](CHANGELOG.md) | Historical status, verification, and release-tracking log preserved from the original README |
| [`docs/performance-reports-and-evidence.tar.gz`](docs/performance-reports-and-evidence.tar.gz) | Sanitized performance and test records |
| [`sdk/README.md`](sdk/README.md) | Five-language SDK guide, TLS fields, and protocol contracts |
| [`proto/cognivium/query/v1/query.proto`](proto/cognivium/query/v1/query.proto) | gRPC streaming query contract |

The development repository also contains `docs/SQL_AND_ORDINARY_OPERATIONS.md`, `docs/PRODUCTION_COMPLETION_PLAN.md`, and `proposal/`; these documents are not part of the public source export.

---

## 🤝 Contributing and Support

CogniviumDB is still in preview; real-world trial feedback, cross-platform verification, and high-quality contributions are all valuable.

- **Try it and report issues**: file reproducible issues with the commit, OS/architecture, commands and config, expected vs. actual behavior, and a minimal reproducer. Do not include real secrets or customer data.
- **Contribute code or docs**: read [`CONTRIBUTING.md`](CONTRIBUTING.md) first. Changes to storage formats, APIs, authorization, or time semantics require an ADR, compatibility notes, and recovery tests; run the relevant gates and `./scripts/verify.sh` before submitting.
- **Performance changes**: include a correctness diff, data scale, latency quantiles, and hardware/media details. Shared-host or virtual-disk results must not be presented as physical-HDD or native-ARM64 conclusions.
- **Help close Partial items** by contributing physical HDD, ARM64, long-running tests, SDK examples, translations or documentation.
- **Security disclosure**: do not disclose vulnerabilities in public issues. Follow [`SECURITY.md`](SECURITY.md) and report reproduction steps, affected versions, and suggested fixes privately through GitHub Security Advisories.
- **Support the project**: if it helps your agent/RAG or auditable knowledge-base work, star the repository, share it with colleagues, run verification on real hardware, or open issues and design discussions to help close the Preview gates one by one.

---

## 📄 License

Licensed under the [Apache License 2.0](LICENSE).
