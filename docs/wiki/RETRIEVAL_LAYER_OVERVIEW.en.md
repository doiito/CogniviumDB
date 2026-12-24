# CogniviumDB Retrieval & Graph Layer Technical Guide

> [**简体中文**](RETRIEVAL_LAYER_OVERVIEW.md) · **English**
>
> Read alongside the [Architecture Overview](ARCHITECTURE_OVERVIEW.en.md) and the
> [Engine Technical Guide](ENGINE_OVERVIEW.en.md). This document focuses on the query language
> and planner (`crates/query`, `src/engine/query/`), multi-channel retrieval and fusion
> (`src/retrieval.rs`, `src/engine/retrieval_authority.rs`, `src/engine/hybrid_claims.rs`,
> `crates/ranking`), index and graph providers (`crates/index-*`, `crates/vector-*`,
> `crates/graph-*`), and optional restricted read-only SQL (`crates/sql-datafusion`). The
> project is in **Production Preview**; some capabilities remain under validation or on
> performance branches — see Section 10.

---

## 1. Positioning and Boundaries of the Retrieval & Graph Layer

In CogniviumDB, the Retrieval & Graph layer sits between the semantic domains and the storage
kernel. It turns read-only requests into candidate recall, relationship expansion, ranking and
fusion, and evidence assembly on a fixed snapshot. It is not a separate database and not a new
source of truth. Its responsibilities can be summarized as:

- **Read-only queries**: parse, bind, policy-rewrite, logically/physically plan, select access
  paths, execute, and verify output under one `QueryContext`; supports a native `MATCH` subset,
  GraphRAG retrieval, and optional read-only SQL.
- **Multi-channel candidate recall**: coordinate full-text (BM25), vector (exact oracle / ANN
  / quantized rerank), learned sparse, scalar/range/temporal, relationship-endpoint seek, and
  graph-proximity paths within a fixed snapshot, tenant, and budget.
- **Deterministic fusion and evidence bundles**: `crates/ranking` performs bounded rank-only
  RRF, then results return to authoritative state to re-check visibility, bi-temporal bounds,
  status, deletion, TTL, permissions, and evidence before producing an `EvidenceBundle`.
- **Indexes as rebuildable derivatives**: manage generation build, activation, rollback,
  reclamation, self-healing rebuild, and exact fallback through the Index SPI; indexes only
  produce candidates and never decide transactional visibility or final answers.
- **Graph expansion and graph analytics**: the Claim graph index provides bounded relationship
  expansion; graph analytics uses a separate SPI and named jobs to produce derived Node-domain
  generations without entering the Claim write path.
- **Restricted read-only SQL**: an optional `sql` feature projects authorized snapshot
  relations as Arrow tables and executes a single `SELECT` under the same tenant, snapshot,
  authorization, and resource boundaries.

It deliberately does **not** take on:

- A general-purpose graph database or full query language; there are no write clauses,
  unbounded paths, dynamic labels/types, user functions, or subqueries, and full
  Cypher/GQL/SPARQL compatibility is not a goal.
- Treating ANN candidate graphs as knowledge relationship graphs; vector proximity, BM25 rank,
  and graph analytics scores are never Claim facts.
- Executing DDL/DML, cross-tenant queries, file reads, or session-parameter changes; SQL accepts
  only a single read-only `SELECT`.
- Implementing concrete page formats, WAL, storage publication, transport authentication, or
  policy evaluation; those belong to storage, Engine, API, and identity/policy layers.
- Writing graph analytics results back into Claims or bypassing staging to create Claims;
  analytics generations store only derived Node rows.

---

## 2. Code Structure and Module Map

The Retrieval & Graph layer combines the query kernel, Engine coordination, ranking/fusion,
index providers, index lifecycle, and compact foundation structures. `crates/query` does not
depend on Engine, WAL, HTTP, or concrete index implementations; `src/engine/query/` and the
retrieval modules access data only through algorithm-neutral SPIs, candidate sets, statistics,
and `AuthorityReadSnapshot`.

```mermaid
flowchart TB
  subgraph SURFACE["Query Entry & Kernel"]
    NATIVE["Native query: Database::query / query_batch / paging & streaming"]
    RAG["GraphRAG retrieval: Database::retrieve / POST /v1/retrieval/graph-rag"]
    SQLAPI["Optional read-only SQL: POST /v1/query/sql / Database::query_sql"]
    PARSER["crates/query: tokenizer / parser / binder / logical operators / stats SPI / explain"]
  end

  subgraph COORD["Engine Query & Retrieval Coordination"]
    QENG["engine/query: planning / access / scalar_access / temporal / relationship_access"]
    QOUT["query::page / streaming / secured / result_memory / query_audit / query_observation"]
    RAUTH["retrieval_authority / indexed_candidates / frozen_claim_index"]
    HYBRID["hybrid_claims: multi-channel candidates / filters / frozen generations / optional rerank"]
    AUTHORITY["AuthorityReadSnapshot fixed-snapshot authority re-check"]
  end

  subgraph FUSION["Fusion & Ranking"]
    RANK["crates/ranking: bounded deterministic RRF"]
    EVID["EvidenceBundle / conflicts / missing evidence / degradation reasons"]
  end

  subgraph PROVIDERS["Index Providers & Graph"]
    IAPI["index-api: IndexProvider / Index / MutableIndex / Analyzer / quantization & partition SPI"]
    FT["index-bm25 / index-bm25-core / index-bm25-paged"]
    VEC["index-ann / index-vector-paged / vector-metric / vector-quantized / vector-rabitq"]
    SPARSE["index-sparse-core / index-sparse-paged / learned-sparse runtime"]
    SCALAR["index-scalar / index-ordered / ordered-statistics / interval"]
    GRAPH["index-graph / graph-topology: Claim CSR/CSC graph expansion"]
    GAN["graph-analytics-api / graph-analytics-native / index-graph-analytics"]
    SQL["sql-datafusion: isolated catalog / host limits / native candidate pushdown"]
  end

  subgraph LIFECYCLE["Lifecycle & Foundation"]
    CAT["index-catalog: generation state machine / watermark / CAS activation"]
    RUNTIME["index-runtime / index-artifact-local / index-memory"]
    BASE["resource-governor / integer-codec / authenticated-map / membership"]
  end

  NATIVE --> PARSER
  RAG --> RAUTH
  SQLAPI --> SQL
  SQL --> QOUT
  PARSER --> QENG
  QENG --> QOUT
  QENG --> AUTHORITY
  RAUTH --> HYBRID
  RAUTH --> RANK
  HYBRID --> RANK
  RANK --> AUTHORITY
  AUTHORITY --> EVID
  QENG --> IAPI
  RAUTH --> IAPI
  HYBRID --> IAPI
  IAPI --> FT
  IAPI --> VEC
  IAPI --> SPARSE
  IAPI --> SCALAR
  IAPI --> GRAPH
  IAPI --> GAN
  FT --> CAT
  VEC --> CAT
  SPARSE --> CAT
  SCALAR --> CAT
  GRAPH --> CAT
  GAN --> CAT
  CAT --> RUNTIME
  RUNTIME --> BASE
```

Main module responsibilities:

| Module | Main responsibilities |
|---|---|
| `crates/query` | Query AST, lexer/parser, type/field/relationship binding, logical and physical plan representation, `StatisticsProvider`/`PhysicalPlanner` extension points, `EXPLAIN` structures, and stable plan digests |
| `src/engine/query/` | Map `QueryContext` to a fixed-tenant/snapshot physical plan; scalar/range/prefix/numeric-range/temporal/relationship-endpoint access, composable candidate intersection, secured queries, paging and streaming sessions, result memory, audit/observation |
| `src/retrieval.rs` | Text, vector, sparse, and graph channel recall on a fixed snapshot; exact fallback, candidate truncation, RRF fusion, evidence/conflict loading, degradation reasons |
| `src/engine/retrieval_authority.rs` | Read visible Claims, Evidence, and conflict relations via `AuthorityReadSnapshot`; account input/result memory and I/O budget; ensure output belongs to the requested snapshot |
| `src/engine/hybrid_claims.rs` and submodules | Native three-channel hybrid retrieval (full-text/vector/learned sparse); filters, business-eligibility callbacks, frozen generation handles, optional measured-cost channel selection and budgeted rerank |
| `src/engine/indexed_candidates.rs` | Scored, bounded native Claim candidate interface; no hidden authority scan or fallback; returns per-channel generation, watermark, and approximate flags |
| `crates/ranking` | Scale-independent RRF primitive: uses only ranks and weights, fixed channel/candidate bounds, deterministic ordering and tie handling |
| `crates/index-api` | `IndexProvider`, `IndexBuilder`, `Index`, `MutableIndex`, `Analyzer`, `VectorAlgorithm`/`VectorQuantizer`/partition SPI, capability and memory contracts, ArtifactStore contracts |
| `crates/index-bm25*`, `index-sparse-*` | Resident oracles and paged BM25/learned-sparse implementations; immutable bases, bounded delta overlays, page-based reads, external builds |
| `crates/index-ann`, `index-vector-paged`, `vector-*` | Deterministic ANN graph, exact rerank, and Recall audit; paged vector 1.3 partitions, point routes, candidate quantization, and FP32 authoritative rerank |
| `crates/index-scalar`, `index-ordered` | Scalar/range/prefix/temporal indexes; ordered directory SPI for logical identities and relationship targets |
| `crates/index-graph`, `graph-topology` | Persistent CSR/CSC adjacency for Claim edges, delta overlays, bounded traversal, and topology invariant checks |
| `crates/graph-analytics-api`, `graph-analytics-native`, `index-graph-analytics` | Graph analytics kernel SPI and native algorithms; per-tenant projection, named jobs, derived generation artifacts, and paged reads |
| `crates/sql-datafusion`, `src/api/sql_route.rs` | Optional read-only SQL adapter and HTTP/gRPC routes; isolated execution environment, host hard limits, native candidate pushdown, and result encoding |
| `index-catalog`, `index-runtime`, `index-artifact-local`, `index-memory` | Generation state machine and watermarks, memory admission and residency accounting, immutable artifact publish/verify/quarantine/reclaim |
| `resource-governor`, `integer-codec`, `authenticated-map`, `ordered-statistics`, `interval`, `membership` | Parent/child memory ledger and device I/O admission; bit-packed integer blocks, authenticated compressed trees, augmented ordered trees, interval trees, blocked Bloom and other compact foundations |

---

## 3. Query Entry, QueryContext, and Restricted Read-Only SQL

### 3.1 Unified Query Context and Native Query

Every query entry first forms a unified `QueryContext`, then goes through the parser, binder,
policy rewrite, logical planning, and physical execution. `QueryContext` includes at least:
tenant, fixed `snapshot_seq`, `valid_time`, absolute deadline, `max_rows`, scan and join-build
row budgets, consistency mode, policy generation, current index generations, and trace mode.
An HTTP tenant can only come from authenticated mapping; query text or parameters cannot
override the tenant or switch databases.

Native query entry points include `Database::query` / `query_with_receipt`, `query_batch`, and
paged/streaming entries. The supported governed language subset includes:

- Single-node or two-node relationship patterns: `Claim`, `Resource`, and `Evidence` reachable
  only through Claim relationships;
- Explicitly directed relationships: `Claim-[:SUBJECT|OBJECT]->Resource`,
  `Claim-[:EVIDENCED_BY]->Evidence`, and bounded `RELATED*1..N` Claim paths (with `N` at most 8);
- Bi-temporal clauses (`FOR VALID TIME AS OF`, `AS OF SYSTEM TIME`), parameterized predicates,
  equality/range/ordering/prefix/`IN` membership filters;
- `RETURN` projections, `COUNT(*)`, multi-key `ORDER BY`, `SKIP`, `LIMIT`, and streaming
  `COUNT(*)`;
- `EXPLAIN` and `EXPLAIN ANALYZE`: the former accesses no data, while the latter returns
  sanitized actual operator statistics, row counts, timing, watermarks, and filter counts
  without filtered row content.

The default snapshot is the durable head at request start; snapshots or system times above the
durable head are rejected. Unknown relationships, unknown fields, write clauses, unbounded
paths, dynamic labels/types, and undeclared procedures are rejected with stable
`UNSUPPORTED_QUERY` or binding errors rather than being ignored. Parameters stay value-bound
and are never spliced back into query text; `LIMIT` defaults to 100, is capped at 10,000, and
cannot exceed `QueryContext.max_rows`.

### 3.2 Optional Restricted Read-Only SQL

The optional `sql` feature provides `POST /v1/query/sql` (plus gRPC and embedded
`Database::query_sql`). Default builds keep the native query entry and do not load DataFusion.
SQL entry points reuse the same `query.execute` authorization, tenant context, snapshot
visibility, and object-policy boundaries:

- **Read-only and isolated**: accepts only a single `SELECT`; rejects DDL/DML, `SET`, `COPY`,
  `INTO`, multiple statements, recursive CTEs, file readers, table functions, and
  `information_schema`. Each statement gets a fresh catalog, single-partition execution, an
  isolated memory pool, and disk spill disabled; controlled projections, filters, aggregates,
  sorts, `DISTINCT`, limited joins, and whitelisted functions are supported.
- **Authorized relations only**: queries registered snapshot tables `claims` and `resources`,
  plus `graph_edges`, `retrieval_hits`, and `claim_evidence` only when explicitly authorized.
  Object-policy mode permits a single data source and restricts retrieval/graph bindings. SQL
  cannot switch databases, switch tenants, read files, modify data, or change session
  parameters.
- **Host hard limits**: SQL text is capped at 16 KiB; cumulative Arrow input at 32 MiB;
  execution memory pool at 32 MiB; output arrays and JSON body at 4 MiB each; returned rows at
  10,000; at most two finite equality joins per statement (zero joins/single source in
  object-policy mode); candidates default to 1,000,000 and cap at 10,000,000; timeout defaults
  to 1,000 ms and caps at 30,000 ms, and timeouts are cooperative rather than presenting
  partial success. Exceeding a limit fails instead of passing the first pages off as full
  statistics.
- **Pushdown and authority re-check**: `id` equality/`IN` point reads, equality/set/range/
  prefix on declared fields, single `COUNT(*)`, ordered-identity `ORDER BY id LIMIT/OFFSET`,
  `graph_edges` document/IRI filtering, and limited-key joins of `retrieval_hits`/
  `claim_evidence` with `claims` can use native indexes/directories as candidate hints. Original
  SQL predicates, tenant, version, bi-temporal visibility, and object policy are still re-checked
  before delivery. Mixed types, historical versions, complex expressions, or unprovable
  equivalence fall back to the generic plan.
- **Temporal statistics and retrieval relations**: in ordinary databases without object
  policy, the `cdb_visible_counts` table function reports visible inventory at multiple valid
  times under a fixed commit; the `retrieval` binding reuses GraphRAG's text, vector, sparse,
  and graph-proximity channels, supports `strict` only, and outer SQL filters/`LIMIT` do not
  change native recall scope.

---

## 4. Binding, Planning, and Access Paths

The query kernel separates logical semantics from physical algorithms. `crates/query` handles
AST, parameter binding, field allowlists, relationship endpoint types, temporal bounds,
aggregation rules, and budget validation, and binds structure, fields, relationships,
direction, hops, ordering, `LIMIT`, snapshot, valid time, planner profile, and parameter
digests into a stable plan digest. Engine's `query/planning.rs` injects tenant/snapshot
statistics, index capabilities, and watermarks, produces the physical plan, and drives
execution.

```mermaid
flowchart LR
  REQ["Request: native query / GraphRAG / read-only SQL"] --> CTX["QueryContext validation: tenant / snapshot / valid_time / deadline / budget"]
  CTX --> PARSE["tokenizer / parser / binder / plan digest"]
  PARSE --> SEC["Mandatory security operators: TenantFilter -> TemporalAsOf -> PolicyFilter -> PredicateFilter"]
  SEC --> PLAN["Statistics and cost planning: physical operators / access paths / family generation"]
  PLAN --> IDX["Index candidates: exact / range / prefix / temporal / relationship seek"]
  PLAN --> SCAN["Authoritative scans / known paths"]
  PLAN --> RECALL["Multi-channel retrieval: BM25 / vector / sparse / graph"]
  IDX --> VERIFY["AuthorityReadSnapshot fixed-snapshot re-check"]
  SCAN --> VERIFY
  RECALL --> RRF["Deterministic RRF / optional rerank / graph expansion"]
  RRF --> VERIFY
  VERIFY --> EXEC["Relationship expansion / aggregation / sorting / paging / streaming"]
  EXEC --> OUT["Result memory accounting + output encoding + sanitized trace"]
  OUT --> ADDED["EvidenceBundle / QueryResponse / SQL Response"]
```

Planning and access-path points:

- **Logical/physical separation**: logical plans express scans, temporal filters, relationship
  expansion, evidence joins, joins, aggregation, sorting, paging, and projection; physical
  plans express `IdLookup`, scalar index scans, relationship-endpoint seek, bounded adjacency
  expansion, hash/nested-loop joins, streaming count, and bounded Top-K sort separately. This
  avoids binding semantics to one index algorithm.
- **Security operators first**: every scan branch must apply tenant, temporal, policy, and
  predicate filters before any join/path; both sides of a relationship filter independently,
  and an authorized ID on one side is never proof of authorization for the other side; row
  object ownership is checked again before final projection.
- **Composable access paths**: multiple range predicates on the same alias/field/type are
  normalized to the strictest bounds and executed as one bounded lookup; prefix uses a shared
  Unicode lexical bound; different constraints in the same ID domain can stably enumerate up
  to three candidate intersections. Only indexes whose descriptors declare the required
  capabilities and whose watermarks cover the target snapshot participate in cost comparison.
  Execution collects all branch candidates before intersection; any stale, failing, or
  over-budget branch discards the whole combination and falls back to authoritative scans.
- **Relationship-endpoint seek**: `RelationshipAccessPlan` expresses Claim/Resource-driven
  strategy, 0..3 driver candidates, and dynamic endpoint seek independently; `SUBJECT`/
  `OBJECT` can be located bidirectionally by Resource ID or Entity canonical ID. Only a
  provider declaring both `Exact` and `RelationshipSeek` with a watermark covering the current
  snapshot participates in planning; historical queries continue to use authoritative joins.
- **Statistics and cost model**: the statistics catalog supplies visible cardinality, capped
  frequencies, average/P95 degree, index entries and watermarks, and predicate-selectivity
  estimates; costs are checked integer scores, and equal costs use a stable enumeration order
  so the same snapshot and profile produce the same plan digest. Explain exposes only estimated
  rows and operators, with coarse fixed-granularity obfuscation for small cardinalities and no
  tenant names, frequency keys, or histogram bounds. Stale statistics or insufficient
  watermarks fall back to safe authoritative scans and mark a degradation reason; statistics
  only affect cost and never replace authoritative filtering.
- **Budgets, deadlines, and determinism**: execution context carries one absolute deadline and
  bounds scanned rows, join-build rows, path frontier, visited edges, output rows, sort rows,
  and estimated JSON bytes; all arithmetic is checked. Relationship BFS records visited by
  `(claim_id, depth)` or edge ID, emits adjacency in canonical order, and fails strict queries
  when frontier/edge/deadline budgets are exceeded. Stable sorting breaks ties by canonical
  row digest, `LIMIT` uses a bounded heap, and `COUNT(*)` streams without materializing full
  results.
- **Paging and streaming**: `query::page` and its `streaming` submodule manage materialized
  and streaming page sessions, directory roots and cursor state, and HTTP/gRPC batches; result
  memory and wire encoding derive child pools from the parent and are charged per batch.
- **Secured query context**: `query::secured` binds identity, policy generation, and delivery
  re-check under object policy control, restricting some cross-domain relationships, SQL
  bindings, and joins; SQL fails closed when it cannot supply bound audit evidence.

---

## 5. Multi-Channel Retrieval, RRF, and Evidence Bundles

### 5.1 Retrieval Entries and Fixed Snapshots

Retrieval entries include `Database::retrieve` (HTTP `POST /v1/retrieval/graph-rag`), native
`Database::hybrid_claim_candidates*` and `Database::indexed_claim_candidates*`, and the SQL
`retrieval` binding. `retrieve` validates request bounds (`max_hops <= 8`, candidates capped
at 100,000, and upper bounds on index work, scan work, materialized bytes, and deadline),
fixes `snapshot_seq` and `valid_time`, and captures an `AuthorityReadSnapshot` at the same
durable head. Current snapshots can use active index channels; historical snapshots use the
exact retrieval path and record a degradation reason. All reads share `IndexWorkBudget`,
scan/materialization budgets, and one absolute deadline.

### 5.2 Candidate Channels

- **Full-text channel**: compatible indexes analyze terms via the Analyzer; BM25 candidates
  score with declared phrase/Any/All modes and fixed parameters. Exact fallback uses the same
  tokenizer over authoritative visible Claims.
- **Vector channel**: exact oracle or persistent ANN/paged-vector generations produce
  candidates; quantization and ANN graphs are for candidate recall only, and final distances
  are reranked by authoritative FP32 vectors. Dimension, metric, and embedding generation are
  pinned at bind/apply time; mismatched dimensions must never silently switch to a
  semantically different provider.
- **Learned-sparse channel**: participates only when an active generation matches the runtime
  model identity/config digest; in `strict` mode a missing, failing, or historical-snapshot
  channel fails, while `best_effort` permits continuing with a reason.
- **Exact entity rule**: Claims whose subject or object Resource ID exactly equals the query
  supplement RRF with bounded provenance rather than overwriting results with raw scores.
- **Graph-proximity channel**: first-pass fused results are ordered and truncated as graph
  seeds. Graph expansion is an independent channel that neither inherits nor mutates seed
  scores; if the graph index is unavailable or its watermark is insufficient, authoritative
  graph traversal takes over and records a degradation reason.

Channels return candidate IDs and within-channel order, not ungoverned raw scores. Candidates
are bounded by `max_candidates`, per-channel limits, index work, and I/O budgets. Results
describe candidates in this request, not corpus-wide match counts; full pages or approximate
results carry `at_candidate_limit` / `approximate` semantics and cannot prove that no other
match exists.

### 5.3 Deterministic Fusion

`crates/ranking` implements bounded, scale-independent reciprocal rank fusion:

- Input is `RankedChannel`: unique channel name, finite positive weight, and candidate IDs in
  best-to-worst order; raw channel scores do not participate.
- Defaults are `rank_constant = 60`, at most 8 channels, 10,000 items per channel, and 50,000
  unique candidates. Empty channels, duplicate channel names, duplicate candidates, invalid
  weights, non-finite accumulated scores, or limit violations return stable `RRF_CONTRACT`
  errors rather than truncating and continuing.
- Contributions accumulate by `(rank, id)` deterministically, and final output is ordered by
  descending score then ascending ID; input channel order does not affect results. Contribution
  records retain channel name, rank, and individual score for sanitized explanation.
- The native hybrid retrieval entry can also apply immutable attribute/condition filters,
  business-eligibility callbacks, frozen generation handles (`FrozenHybridClaims`, bounded by
  capacity and result memory), an optional optimizer calibrated on measured channel cost, and
  budgeted reranking. Reranking processes only a leading portion after fusion, must return a
  finite score for every input, and shares the original budget; it cannot read indexes or text
  caches to enlarge the budget.

### 5.4 Authority Re-check and Evidence Bundles

Fused results must return to `AuthorityReadSnapshot` for final filtering and evidence assembly:

- Re-check tenant, Claim status, valid/system time, tombstones, deletion proofs, TTL, object
  policy, and all business predicates item by item; candidate IDs never bypass authoritative
  reads. Graph seeds have passed one authority check, but new graph-expanded candidates are
  checked again.
- Assemble conflict relations (only currently open contradictions involving returned Claims,
  bounded), Evidence entries (verifying tenant and `commit_seq <= snapshot`),
  `missing_evidence`, `truncated`, and `degradation` reasons. Exceeding conflict/evidence limits
  only marks truncation and never returns unchecked objects.
- The tenant policy generation captured at retrieval start is re-checked before return; if
  policy changed, the request is rejected so long-running queries cannot leak computed content
  after revocation.
- `strict` is the default: an expected optional channel that is unavailable or whose watermark
  does not satisfy the request fails; ordinary index failures fall back to exact paths with an
  explicit degradation record, and only `best_effort` allows continuing with reasons. Neither
  mode bypasses permission, tenant, bi-temporal, or evidence re-checks.
- `indexed_claim_candidates` is a native candidate surface with no hidden fallback: it rejects
  non-current durable snapshots and never returns partial responses on failure, leaving the
  caller to perform bounded authority re-checks at the preserved `snapshot_seq`; index scores
  are never wrapped as facts.

---

## 6. Index SPI and Index Families

### 6.1 Index SPI and Capability Negotiation

An index is a lifecycle-bearing candidate accelerator, not a parallel database. Primary data,
MVCC, ACLs, bi-temporal bounds, Claim status, and evidence are decided by authoritative storage;
all providers implement the same stable contracts:

- `IndexProvider` provides `provider_id`, `capabilities`, `validate`, `build_memory`,
  `open_memory`, `create`, and `open`; `IndexBuilder` handles `ingest`/`finish`; `Index`
  provides `descriptor`, `watermark`, `search`, `statistics`, `verify`, and
  `resident_memory_bytes`; `MutableIndex` adds `apply_memory`, `apply`, and `flush`.
- `IndexDescriptor` pins index identity, domain, capability set, format version, generation,
  and config digest. `CapabilitySet` describes query capabilities (`Exact`, `Range`,
  `NumericRange`, `Prefix`, `FullText`, `Phrase`, `VectorKnn`, `VectorRerank`, `GraphExpand`,
  `GraphAnalytics`, `Temporal`, `RelationshipSeek`, `LearnedSparse`), consistency, prefilter,
  and delete support. Queries may use only capabilities explicitly declared by the descriptor
  and validated against schema.
- `IndexWatermark` binds `base_seq`, `delta_seq`, schema generation, and policy generation.
  For target snapshot S: delta equal to S may serve candidates followed by re-check; delta
  less than S with `DeltaAware` merges exact catch-up of missing deltas; `Strict` without
  catch-up waits until deadline then exact-degrades or fails; `EventuallyConsistent` may serve
  an older watermark while delete/ACL/tenant checks still use S; delta greater than durable
  head is immediately quarantined.
- **Memory contract**: `IndexMemoryEstimate { peak_bytes, retained_bytes }` is a checked
  allocation-ownership upper bound, not RSS. `index-runtime` admits against the caller's parent
  pool before create/open/apply, verifies actual charge after the operation, and binds a
  non-copyable reservation to the last `Arc` owner of the handle. A missing contract returns
  `INDEX_MEMORY_CONTRACT` and cannot be bypassed with zero defaults.
- **Artifact contract**: `ArtifactStore` works through byte interfaces and does not understand
  BM25/ANN content. Publication writes a temporary generation, syncs each file, creates a
  canonical manifest with strong digests, syncs directories, and atomically publishes; a
  published generation is immutable. File names allow only restricted relative components,
  rejecting absolute paths, `..`, links, and duplicates; unknown types or versions return
  `UNSUPPORTED_CAPABILITY` and fail closed.
- **Sub-SPIs**: `Analyzer`, `VectorAlgorithm`, `VectorQuantizer`, vector partitioners, and the
  graph-analytics `GraphAnalyticsKernel` are assembled through immutable registries. Analyzers
  emit terms, positions, and byte offsets, bind provider version/config digest, and
  declare/validate output shape and memory bounds.

### 6.2 Index Families

| Index family | Implementation modules | Main capabilities and constraints |
|---|---|---|
| Resident full-text BM25 | `index-bm25`, `index-bm25-core` | Immutable dictionary/postings/doc table with bounded delta overlay; fixed `k1`/`b`/IDF; Analyzer handles CJK unigram+bigram and Latin normalization; stable tie-break; updates/deletes remove old delta before applying, exceeding thresholds triggers shadow rebuild |
| Paged full-text BM25 | `index-bm25-paged` | Versioned meta/directory/data files with delta-coded positions; bounded page reads and separate query-memory admission; external builds, page checks, semantic scrub, and full artifact verification |
| Resident ANN vectors | `index-ann` | Deterministic layered adjacency graph, exact vector table, bounded delta exact scan, exact rerank, and Recall audit; per-tenant entry points forbid cross-tenant adjacency; delete bitmap plus authority re-check |
| Paged vectors | `index-vector-paged`, `vector-*` | Format 1.3 point routes, partition directories, candidate quantization (FP16/BF16/SQ8, PQ8/OPQ8, RaBitQ), and FP32 authoritative rerank; fixed dimension, metric, curvature, and quantization identity; negotiated L2/Cosine/IP/Poincaré/Lorentz capabilities |
| Learned sparse | `index-sparse-core`, `index-sparse-paged` | Owns neither tokenization nor model inference; indexes only validated vocabulary ordinals and weights; paged meta/terms/postings/documents; model identity/config-digest binding; off by default and requires compatible runtime |
| Scalar & temporal | `index-scalar`, `ordered-statistics`, `interval`, `index-ordered` | Type-isolated string/numeric equality, range, prefix, and temporal indexes; ordered identity directory uses narrower `OrderedIdentityProvider` SPI (no persistent generation, stable `id@version`, in-process rebuild and watermark checks) and is not misrepresented as a persistent artifact format |
| Claim graph | `index-graph`, `graph-topology` | Persistent CSR/CSC bidirectional adjacency, delta overlay, bounded multi-hop traversal, and complete authoritative fallback; stores no Claim text, Evidence, or ACL content |
| Graph analytics | `graph-analytics-api`, `graph-analytics-native`, `index-graph-analytics` | Independent `GraphAnalytics` capability separate from `GraphExpand`; named jobs emit derived Node rows; V1 eager and V2 paged six-file artifacts |
| Restricted SQL | `sql-datafusion` | Isolated catalog/memory pool, whitelisted functions, limited joins, host hard limits, native candidate pushdown, final SQL/authority predicate re-check |

---

## 7. Claim Graph, Graph Expansion, and Graph Analytics

### 7.1 Claim Graph Logical Mapping and Physical Format

The Claim graph maps currently visible Verified/Contested Claims to directed edges:

```text
edge_id           = claim.id
tenant            = claim.tenant_id
source            = claim.subject
destination       = claim.object.resource_id() or none
relationship_type = claim.predicate
valid interval    = [claim.valid_from, claim.valid_to)
source_commit     = claim.system_from or fixed shadow snapshot
```

Source and destination use tenant-qualified vertex keys so the same canonical identity cannot
connect across tenants; multiple Claims with the same source/destination/predicate are stored
independently by edge ID; text-only Claims without a destination Resource still enter the
source CSR so Claims sharing a subject can discover one another. Graph artifacts store only
edge rows, topology, and adjacency, never raw Claim text, Evidence, or ACL content.

The physical format includes:

- **Edge rows and CSR/CSC**: edge rows are strictly sorted by `(tenant, edge_id)` and contain
  source ordinal, optional destination ordinal, relationship type, valid interval, and source
  commit; the vertex dictionary is sorted by tenant and ID. CSR offsets give each source's
  edge slice and CSC offsets give each destination's slice; slices are sorted by edge key,
  source-only edges enter CSR only, self-loops appear once in each direction, and multi-edges
  keep distinct edge ordinals. Disk counts/offsets use fixed-width little-endian values; Claim
  graphs use compact u32 resident offsets while retaining u64 on disk. Reads check counts and
  remaining bytes first, then verify u32 representability and bounds; unknown versions,
  non-canonical order, trailing data, incomplete files, or out-of-range offsets are rejected.
- **Topology verification**: verification first checks that offsets cover the whole direction,
  row ordinals are strictly increasing and match row positions, CSR contains all edges exactly,
  and CSC contains all destination-bearing edges exactly. The check needs only constant extra
  space and catches missing, duplicate, and out-of-range incidences.
- **Delta overlay**: stores only the final per-edge overrides after the base watermark
  (`Some(EdgeDocument)` or a tombstone) plus tenant-scoped ordered out/in delta posting edge
  IDs. An update removes old overlay postings before inserting new ones; queries skip base
  slices overridden by `changes` and merge delta slices so an edge cannot be returned from both
  base and overlay. Deletes keep tombstones until the next base generation to prevent base
  edges from reappearing. Batch apply preflights unique affected keys, final live edge count,
  final overlay key count, and all payloads before in-place commit; a watermark permits multiple
  edges in the same sequence batch but forbids regressions across batches, and noop only
  advances the watermark.

### 7.2 Bounded Graph Expansion

Graph expansion uses the submitted seed edge set as the initial frontier:

1. Deduplicate and sort seeds; seeds are only starting points and do not automatically enter
   the returned set.
2. At each hop, read the current overlay-or-base row of frontier edges to obtain endpoints.
3. In order, read base CSR, base CSC, out delta, and in delta, applying overrides/tombstones,
   tenant, relationship type, valid interval, and visited filters.
4. Form a stable next layer of edge IDs, emit candidates ordered by `(hop, edge ID)` with scores
   such as `1 / hop`, and stop descending once `limit` is reached.
5. Cycles terminate via the visited edge set; every 256 row/ordinal accesses checks the absolute
   deadline, and adjacency reads consume the I/O budget using a fixed byte model. If `limit`
   exceeds remaining candidate budget, failure occurs only when actual unique output exceeds
   the budget; successful exits consume the actual candidate count once.

`CandidateSet.authoritative_acl_checked = false`. Engine must re-verify Claim tenant, status,
system/valid intervals, and deletion state at the requested snapshot and valid time before
returning; GraphRAG's final `EvidenceBundle` also checks Evidence ownership and snapshot. Any
of the following forbids using candidates and triggers authoritative graph traversal or
fail-closed failure: query snapshot beyond runtime watermark, descriptor lacking
`GraphExpand`, artifact/topology/edge-row/overlay verification failure, overlay over admission
limits, insufficient deadline/candidate/I/O budget, or illegal provider domain/snapshot/ID/
score. Native `RELATED*1..8` and retrieval's `max_hops <= 8` remain bounded, explicitly
directed, and deterministically ordered; there are no unbounded paths or general graph pattern
matching.

### 7.3 Graph Analytics Derived Generations

Graph analytics is not a `GraphExpand` candidate and does not masquerade as relationship
traversal. `graph-analytics-api` provides verifiable `GraphProjection`, `GraphAccess`,
`GraphReadBudget`/`GraphReadReceipt`, and an object-safe `GraphAnalyticsKernel` SPI and registry
independent of Engine or the filesystem. `graph-analytics-native` implements PageRank/PPR,
Weakly Connected Components, Louvain, Leiden with intra-community connectivity refinement,
in/out/total degree, harmonic closeness, exact/sampled Brandes betweenness, and
Jaccard/Cosine/Adamic-Adar similarity. Non-finite floats, invalid configs, out-of-range
ordinals, deadline, and candidate budgets fail closed.

`index-graph-analytics` projects Verified/Contested Claim edges by tenant at a fixed authority
snapshot, preventing tenants from sharing PageRank teleport mass; configs express PPR seeds and
similarity pairs as stable Resource IDs and resolve ordinals only at build time. Each named job
records source snapshot/generation, algorithm version, canonical config digest, seeds, actual
iterations, `converged`, and `approximate`; outputs are derived Node rows and never enter the
Claim write path. Any visible Claim edge change only sets `stale_since` and queues the unified
rebuild queue, current queries fail closed, and maintenance rebuilds from a newly fixed snapshot
with CAS activation. V2 paged artifacts contain six files — metadata, vertices, topology,
scores, memberships, and checksums — with bounded Raw/LZ4/Zstandard pages, per-page encoded and
decoded CRCs, file CRC and BLAKE3, manifest binding descriptor/config/watermark, paged reads,
verified range-open, full-artifact scrub, restart/backup/restore, and generation reclamation.

---

## 8. Compact and Succinct Data Structure Optimization

The Retrieval & Graph layer uses compact/succinct structures in several foundational algorithms
to reduce resident memory, page count, decode allocations, and I/O amplification without
changing canonical semantics, verifiability, or public contracts. These structures serve both
current correctness baselines and shared foundations for performance branches aimed at
mechanical disks and larger-than-memory workloads:

- **Bit-packed integer blocks**: `integer-codec` splits integer columns into 128-value blocks,
  chooses between Raw64 and FOR-BitPack, and carries dual per-block CRCs, headers/footers, and
  limit checks; this serves monotonic or fixed-width sequences such as timestamps, adjacency
  bounds, and ordinals. Typed adapters and checked reads/writes keep validation intact rather
  than trading checks for size.
- **Postings and position encoding**: paged BM25 uses delta-coded positions, incremental
  varints, and bounded page containers; non-phrase queries keep only term frequencies after
  full validation, saving placeholder position arrays; learned-sparse posting pages preserve
  raw `f32` weight bits so quantization does not alter ranking semantics. Full-text/sparse/vector
  pages use fixed-width versioned containers with page CRCs, and long postings are consumed in
  bounded windows.
- **Vector quantization and bit planes**: FP16/BF16/segmented SQ8, PQ8/OPQ8, and RaBitQ 1/4/7-bit
  (including extended bit planes, deterministic FHT/Kac rotation, centered sign codes, and
  per-vector distance/error factors) compress high-dimensional vectors into compact candidate
  codes. Quantized codes only feed candidate recall; final distances come from authoritative
  FP32 vectors, and Recall gates plus fixed metric/curvature/dimension identity prevent semantic
  drift.
- **Contiguous adjacency and topology**: Claim graphs and graph analytics use contiguous
  CSR/CSC slices with deterministic dense vertex ordinals; construction counts in place and
  fills in reverse, avoiding per-row temporary array headers. Claim graphs retain u64 offsets on
  disk and use u32 resident offsets to reduce residency; ANN candidate graphs and knowledge
  relationship graphs keep separate semantic domains and verification.
- **Compressed maps and augmented ordered structures**: `authenticated-map` uses a compressed
  binary radix tree with canonical node encoding, digests/proofs, and bounded node visits for
  immutable authenticated key/value directories; `ordered-statistics` is an augmented AVL tree
  storing subtree weights/key counts for logarithmic prefix and range sums; `interval` is an
  augmented AVL tree with `max_end` for half-open interval overlap queries; `membership`'s
  12-bit blocked Bloom filter provides fast rejection only — false positives only add reads and
  it is never an authority or a basis to skip beyond provably absent ranges.
- **Systematic succinct-structure optimization branches**: performance branches treat ordered
  keys, monotonic sequences, bitmaps, and governed page access as shared foundations across
  immutable columnar segments/group directories (restart-point full keys + prefix compression,
  fixed/local FOR and blocked Elias-Fano, per-block selection retaining the original
  representation), vector routes/partition directories, graph adjacency bounds, BM25/learned-
  sparse long postings, and workload-tailored directions such as LOUDS, Wavelet Matrix, and
  RLBWT. Only implementations passing full cost, correctness differential, cross-architecture,
  and media-gain gates enter default paths; persistent formats and public semantics stay
  unchanged, and many optimizations remain off by default or in proposal/validation status.

Compact representations are also resource-governed: candidate representations, necessary
resident descriptors, scratch, and old/new generation coexistence during build, open, and swap
are counted in peak admission. Representation is chosen from true cost where possible and
long-term coexistence of legacy and compact forms is avoided. Insufficient resources retain
stable error and retry semantics rather than turning compression failure into silent
degradation.

---

## 9. Lifecycle, Degradation, Security, and Resources

### 9.1 Index Generations and Maintenance

- **Build and publish**: an index runs a shadow build at a fixed snapshot and writes an
  immutable staging artifact, followed by manifest verification, reopen, structural/digest
  validation, exact sampling, and Recall gates. Persistent providers must reopen verified
  handles and cannot treat an unverified build handle as an active generation.
- **Activation, rollback, and reclamation**: activation is a single Catalog CAS transaction; the
  old generation becomes retired and is not reclaimed while reader `Arc` leases, fixed
  snapshots, backup references, or retention periods remain. Once reclaim conditions hold, the
  artifact store moves it into quarantine and delays cleanup. Rollback also goes through the
  Catalog state machine and never rewrites immutable artifacts in place.
- **Startup and verification**: open re-verifies the active generation's manifest, structure,
  digests, and directory set; verification failures enter quarantine and queue rebuild or exact
  fallback. `verify` and index scrub cover active artifacts, and `FullArtifact scrub` can check
  every data page without copying an entire file or graph.
- **Incremental sync and self-healing**: after a successful commit,
  `synchronize_indexes_after_commit` projects Claim/Resource/Memory changes into index deltas
  applied independently per generation. A single provider failure affects only its own health
  and exact fallback, not other indexes. When overlay limits, dimension changes, structural
  errors, or sustained writes prevent delta application, the channel switches to
  `degraded_exact`, records structured health, and queues a shadow rebuild. At most one pending
  rebuild exists per logical index, and later failures only advance the trigger watermark. Only
  failure of the authoritative commit or exact fallback itself makes the database not-ready;
  derivative failure never rolls back a successful commit.

### 9.2 Degradation Semantics and Fail-Closed Behavior

Degradation must be explicit and traceable and cannot pass stale candidates off as current:

- When a query snapshot lags the index watermark, the provider's consistency capabilities
  determine catch-up, wait-until-deadline, or authoritative scan fallback; `strict` queries
  return a stable error or reasoned exact degradation when requirements cannot be met and never
  silently return incomplete results.
- Text/vector/graph index failures during retrieval record `index fallback` or `graph index
  fallback` and use authoritative fallback; when the expected learned-sparse channel is
  unavailable, `strict`/`best_effort` determine failure versus continuation with reasons.
- `degradation`, `truncated`, `at_candidate_limit`, `approximate`, and rebuild-queue reasons
  surface in `EvidenceBundle.trace`, query responses, or health views; Explain never exposes
  filtered content, raw vectors, or sensitive fields.
- Missing/corrupt artifacts, catalog/artifact mismatch, overlay overflow, illegal provider
  results, RRF contract violations, and budget exhaustion all fail closed; fallback returns only
  to the authoritative path at the same snapshot and never guesses or completes across tenants.

### 9.3 Security Boundaries, Resources, and Observability

- **Identity and tenants**: tenants come from API authentication; every scan branch enforces
  `TenantFilter`, both relationship sides filter independently, and object ownership is checked
  again before final projection. SQL cannot switch databases/tenants, read files, or change
  session parameters; object-policy mode restricts data sources, joins, and retrieval bindings
  and requires per-batch authorization and delivery re-check; missing bound audit evidence is
  rejected.
- **Query context and policy generation**: `QueryContext` fixes policy generation, and
  retrieval re-checks policy epoch before return. `Explain`/`query_observation`/`query_audit`
  record only operators, estimated/actual rows, timing, watermarks, filter counts, and
  degradation reasons, never row values, tenant names, raw query vectors, or evidence bodies.
- **Memory and I/O**: query result memory (`query_result_memory`), wire memory
  (`query_wire_memory`), `IndexMemoryRuntime`, paged full-text/vector/sparse query memory,
  streaming page sessions, and frozen generation handles derive child pools from the parent and
  charge RAII reservations. Index build/open/apply admit `peak_bytes`/`retained_bytes` and
  verify actual charge separately; graph analytics, external builds, and SQL execution pools
  have explicit budgets, and RSS estimates never replace ownership contracts.
- **Budgets and deadlines**: every operator, scan, join build, graph hop, posting page, vector
  rerank, page, and output encoding shares the absolute deadline; `IndexWorkBudget`, candidate
  counts, I/O bytes, scanned rows, and materialized bytes are hard constraints. Exceeding them
  returns structured errors or explicit degradation, never undeclared partial results.
- **Observability**: health and query traces expose logical index, runtime/catalog generation,
  base/delta watermark, artifact bytes, edge/vertex/adjacency/overlay counts, requested/actual
  hops, visited adjacency, candidate counts, authority filter counts, actual backend, and
  degradation reasons. Metrics avoid high-cardinality labels such as tenant/term/Resource ID;
  graph analytics and SQL provide additional governed parse/scan statistics.
- **Post-commit sync boundary**: coordinated derivative sync and Retention after releasing the
  commit lock still follow Engine readiness and backpressure semantics; derivative failure does
  not roll back a successful commit but may close the readiness flag and trigger the rebuild
  queue.

---

## 10. Test Support and Current Boundaries

### 10.1 Test and Verification Support

- **Contracts and fault injection**: `index-testkit` and provider tests cover descriptor/config
  validation, build/open/apply memory contracts, artifact publication, corruption/truncation/
  trailing data, crash/restart, quarantine/rebuild, and exact fallback; ArtifactStore tests
  cover path traversal, duplicate publication, partial files, fsync/rename failures, and
  capacity protection.
- **Differential and oracle checks**: query parser/binder/planner tests cover keywords, escaping,
  parameters, unknown fields/relationships, mixed aggregation, future snapshots, and plan
  digest stability. Executors compare hash/nested-loop, relationship paths, duplicate edges, and
  cycles against naive oracles; Claim graphs compare CSR/CSC traversal and delta updates against
  an independent `BTreeMap<endpoint, edges>` oracle; vectors check Recall, deletion, filtering,
  and rerank against an exact FP32 oracle; SQL compares native candidate plans with generic
  plans across visibility, bi-temporal bounds, residual predicates, graph relations, and
  retrieval relations.
- **Resources and boundaries**: budget/deadline tests cover candidates, scans, join builds,
  graph frontiers/edges, postings/vector pages, result memory, and output encoding; graph
  analytics covers seven algorithm classes, two tenants, paging, six-file FullArtifact scrub,
  backup/restore, and cross-architecture gates; SQL tests cover read-only rejection,
  object-policy restrictions, audit rejection, and sanitized observation.

### 10.2 Current Boundaries

The project is in **Production Preview**; the following boundaries must be read separately from
implemented capabilities:

- **Language and SQL scope**: native queries are a governed read-only subset, not full
  Cypher/GQL; there are no write clauses, unbounded paths, dynamic labels/types, user functions,
  subqueries, or mixed aggregation without a group key. Read-only SQL is an optional feature
  limited to single `SELECT`, finite equality joins, whitelisted functions, and authorized
  relations; object-policy controlled entries, bound audit evidence, some types/index pushdown,
  and historical versions remain limited; object-policy mode restricts joins/retrieval
  bindings, and timeouts are cooperative. It is not a claim of full SQL compatibility or
  production-grade general analytical engine certification.
- **Conservative defaults**: defaults retain Raw pages, exact vector oracle, and authoritative
  fallback; advanced persistent BM25/vector/paged indexes, learned sparse, Claim graph, and
  graph-analytics generations require explicit build and activation; learned-sparse models are
  off by default and require compatible runtime. ANN, quantization, and graph analytics supply
  only candidates or derived Node rows, while final visibility, FP32 distance, and Evidence
  always return to authoritative state.
- **Open graph-analytics gates**: persistent software gates cover seven algorithm classes, two
  tenants, paging, six-file verification, and lifecycle, but physical HDD multi-codec
  performance/tail latency, large-scale cold reads, concurrent read/write and background rebuild
  interference, full native ARM64 matrix, and remote cross-architecture producer/consumer
  reciprocity remain open per verification records; current warm/virtual-disk results are not
  production media certification.
- **Compact structures not yet default everywhere**: `integer-codec`, u32 resident offsets,
  compressed radix trees, augmented ordered trees, and blocked Bloom already serve foundational
  paths, but restart-point prefix compression, blocked Elias-Fano, LOUDS, Wavelet Matrix, RLBWT,
  local FOR, and similar systematic optimizations remain on performance branches, measured
  selection, or proposal validation. They do not change default persistent formats or public
  semantics, and gains must be proven separately with correctness, resource, and real-media
  evidence.
- **Out of scope**: distributed sharding, consensus, automatic failover, cross-node multi-writer
  clusters, general SPARQL/Cypher/GQL compatibility, and general SQL analytical engines are
  outside the current scope; replication and replica management are explicit managed
  operational flows. Performance and reliability claims must refer to corresponding gates and
  verification records and cannot be extrapolated from one warm or virtual-disk run.

---

*This document focuses on Retrieval & Graph layer responsibilities, implementation mechanisms,
and current boundaries; specific configuration, error codes, gates, and performance evidence are
governed by source code, related design/verification documents,
`docs/wiki/ARCHITECTURE_OVERVIEW.en.md`, and `docs/wiki/ENGINE_OVERVIEW.en.md`.*
