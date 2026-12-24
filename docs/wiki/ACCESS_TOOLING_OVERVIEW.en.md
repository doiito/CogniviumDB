# CogniviumDB Access and Tooling Layer

> **English** · [**简体中文**](ACCESS_TOOLING_OVERVIEW.md)
>
> Read alongside the [Architecture Overview](ARCHITECTURE_OVERVIEW.en.md),
> [Engine](ENGINE_OVERVIEW.en.md), [Retrieval Layer](RETRIEVAL_LAYER_OVERVIEW.en.md),
> [Semantic Governance Layer](SEMANTIC_GOVERNANCE_OVERVIEW.en.md),
> [Storage Kernel Layer](STORAGE_KERNEL_OVERVIEW.en.md), and
> [Resource Governance and Foundation Layer](RESOURCE_GOVERNANCE_FOUNDATION_OVERVIEW.en.md)
> documents. This document covers CogniviumDB's main external access surfaces: the HTTP/JSON v1 API,
> gRPC streaming queries and restricted read-only SQL, the embedded Rust API, the C ABI,
> the `cogniviumd` daemon and operational commands, the five-language SDKs, and the
> `cognivium-mcp` adapter. It also explains the shared protocol version, request security context,
> error envelope, transport security, and limit contracts. The project is in **Production Preview**.
> Section 10 separates implemented capabilities from the gates that remain open; passing scoped
> verification does not amount to whole-product production certification.

---

## 1. Positioning and Boundaries of the Access and Tooling Layer

### 1.1 Position in the Architecture

The access and tooling layer sits above all core business layers. It turns the capabilities of the
Engine, retrieval, semantic governance, security and retention policy, and storage kernel into
interfaces that are well-defined, verifiable, and operable. It does not reimplement business rules:
it delivers requests safely into one business core and returns business results, errors, and
lifecycle constraints to callers.

The layer has two kinds of responsibility. The first is **protocol adaptation**: HTTP/JSON, gRPC,
the C ABI, MCP stdio, and Rust method calls each have different framing, lifetimes, and flow-control
rules, but all converge on the same Engine operations and authorization model. The second is
**boundary governance**: every entry point handles the protocol version, Bearer credentials,
purpose and workspace context, deadlines, request/response size limits, resource budgets, transport
binding, sensitive-value redaction, and failure cleanup.

```mermaid
flowchart TB
  subgraph Clients["Client and caller processes"]
    C1["HTTP/JSON client"]
    C2["gRPC client"]
    C3["Embedded Rust caller"]
    C4["C ABI caller"]
    C5["Five-language SDK"]
    C6["cognivium-mcp"]
  end
  subgraph Access["Access and tooling layer"]
    A1["HTTP/JSON v1 routes"]
    A2["gRPC adapter"]
    A3["Rust library API"]
    A4["C ABI"]
    A5["cogniviumd"]
    A6["MCP stdio adapter"]
  end
  subgraph Controls["Cross-cutting controls"]
    T1["Protocol version and request context"]
    T2["Authentication and policy SPI"]
    T3["Transport binding, TLS/mTLS, and limits"]
    T4["Error envelope / gRPC status"]
  end
  subgraph Core["Core and governance layers"]
    E1["Engine / query and write API"]
    E2["Retrieval / Semantic / Schema"]
    E3["Security / Retention / Replication"]
    E4["Storage Kernel / Resource Governance"]
  end
  C1 --> A1
  C2 --> A2
  C3 --> A3
  C4 --> A4
  C5 --> A1
  C5 --> A2
  C6 --> A6
  A6 --> A1
  A5 --> A1
  A5 --> A2
  A1 --> T1
  A2 --> T1
  A1 --> T2
  A2 --> T2
  A3 --> E1
  A4 --> E1
  A1 --> T3
  A2 --> T3
  T1 --> T4
  T2 --> E3
  T3 --> E1
  A1 --> E1
  A2 --> E1
  E1 --> E2
  E1 --> E3
  E1 --> E4
```

### 1.2 Main Responsibilities

- **Protocol routing**: Axum routes for HTTP/JSON v1, health checks, metrics, query paging, and
  optional read-only SQL, plus HTTP/2-based `QueryService.StreamPages` and `SqlService.Execute`.
- **Identity-to-principal conversion**: converts Bearer credentials, request context headers,
  transport sessions, and object-security controls into an `AuthorizedPrincipal` carrying tenant,
  subject, capability set, policy generation, and context digest.
- **Security and resource boundaries**: performs protocol version checks, authentication, and
  context normalization before reading the request body; rechecks readiness, authorization, and
  session witnesses before delivering responses or stream frames; rolls back page sessions and
  releases reservations on failure, cancellation, or drop.
- **Embedded and local integration**: provides the `cogniviumdb` Rust library, stable C ABI symbols
  and versioned operations, Arrow C Stream export, and offline operational subcommands that reuse
  the same Engine.
- **Client and agent integration**: makes database capabilities available to applications and agent
  hosts through shared-contract Go, Java, Python, TypeScript, and Rust clients, and through a stdio
  MCP server constrained by a tool allowlist.
- **Operability**: exposes an authenticated health and metrics surface, emits structured errors with
  trace identifiers, and uses `cogniviumd` for serving, TLS reload, authorization reload, replication
  maintenance, and graceful shutdown.

### 1.3 Explicit Boundaries

- **It does not replace authorization policy**: the access layer performs authentication, context
  extraction, capability checks, and constraint checks, but tenant, subject, capabilities, and policy
  generation come from an `AuthorizationProvider` or equivalent reloadable authorizer. It does not
  treat a single API-key mapping as a complete enterprise IAM system.
- **It does not redefine the query language or business rules**: gRPC, the C ABI, and SDKs all reuse
  the v1 JSON/Engine contract. Protobuf only supplies bounded streaming framing, and Arrow C Stream
  only changes result delivery; neither creates a second query semantics.
- **It does not promise unbounded capacity**: request bodies, responses, SQL, pages, stream frames,
  FFI input/output, MCP frames, and JSON nesting depth all have limits. Exceeding a limit fails
  closed or returns retryable backpressure instead of silently allocating more memory.
- **It does not decide consistency for callers**: SDKs do not auto-follow pages, auto-retry writes,
  auto-refresh CAS, or advance cursors. A `409` cursor error requires the caller to decide whether to
  restart from the beginning or terminate. MCP approval references must also be supplied by the caller.
- **The tool adapter is not a database server**: `cognivium-mcp` does not open the database directory
  directly; it accesses the stable HTTP API. It currently supports stdio only, and remote transport
  remains disabled until authentication, Origin, proxy-trust, and rate-limit gates are complete.
- **No production certification is claimed**: the C ABI does not yet cover all management operations,
  SDK typed coverage and long-term compatibility matrices are still expanding, MCP remote transport
  is not enabled, gRPC sustained-load and soak gates, independent security audit, and native ARM64
  evidence remain to be completed.

### 1.4 Design Orientation

The access layer is **explicit, fail-closed, rollback-capable, and auditable**. A protocol version
mismatch is rejected before the business handler; missing or invalid Bearer credentials, duplicate
context headers, invalid TLS configuration, and non-private files fail at startup or at the request
boundary; opaque query-page and session tokens are bound to credentials, tenant, policy generation,
process state, and transport session, so they cannot be transferred to another caller. Every business
error is returned through a uniform envelope or canonical gRPC status, and credentials, private keys,
query text, and TLS material do not leak through errors, debug output, or SDK string representations.

The layer also separates **capability existence from default enablement**: read-only SQL routes are
gated by the build-time `sql` feature; MCP exposes five read-only tools by default, while write,
retention-management, audit-read, and dual-approval governance tools must be explicitly added to the
allowlist; the C ABI security session is enabled only when both `api_keys` and an absolute
`security_anchor_control_file` are configured. Deployers can therefore compose the required access
surfaces under least privilege.

---

## 2. Code and Access Surface Map

### 2.1 Code and Module Layout

| Location | Responsibility |
|---|---|
| `src/lib.rs`, `src/engine.rs` | Embedded Rust API and Engine core; the root library uses `#![forbid(unsafe_code)]` and re-exports Engine, budget, index/semantic, security, and retention types |
| `src/api.rs` and `src/api/*` | Axum router construction, protocol-version middleware, health and metrics, error envelope, authorization extractors, query/page, SQL, gRPC, replication, and retention routes |
| `src/bin/cogniviumd.rs` and `src/bin/cogniviumd/*` | Service and operational subcommands, TLS/authorization sources, encrypted-serving options, managed replica, and security-anchor runtime |
| `crates/client` | Rust HTTP and gRPC client (`cognivium-client`), `ClientConfig`, typed helpers, `Transport` SPI, and TLS material loading |
| `crates/ffi` | C ABI v1.9 header, exported functions, handle and output-buffer registry, operation dispatch, security session, and Arrow C Stream |
| `crates/mcp-server` | `cognivium-mcp` stdio service, capability catalog, tool implementations, strict JSON frame reader, and private approval broker |
| `crates/transport-tls` | Server-side TLS listener, certificate/key/CA loading, connection session identity, SPIFFE extraction, and reload control |
| `sdk/go`, `sdk/java`, `sdk/python`, `sdk/typescript` | Four language client implementations and their build/test suites for the shared contract |
| `proto/cognivium/query/v1` | `query.proto` and `sql.proto`, defining gRPC streaming query and unary SQL wire messages |
| `sdk/contract` | Shared endpoint, credential, Golden JSON, SQL, schema/semantic page, retention, and C ABI manifest fixtures |
| `docs/openapi.yaml` | OpenAPI 3.1.0 documentation for HTTP/JSON v1, including protocol, context, and approval headers and the error envelope |
| `docs/`, `scripts/`, `tests/` | Protocol, TLS, MCP, SDK, C ABI, and gRPC documentation, check scripts, and integration/performance verification |

### 2.2 Access Surface Map

| Access surface | Entry point | Wire format | Typical caller | Streaming/paging | Authentication and boundary |
|---|---|---|---|---|---|
| HTTP/JSON v1 | `src/api.rs` routes and `POST /v1/query`, etc. | JSON + HTTP headers | Applications, operational scripts, SDKs, MCP | `/v1/query/pages` and schema/semantic paging | Bearer + optional purpose/workspace; version header; uniform envelope |
| gRPC query stream | `/cognivium.query.v1.QueryService/StreamPages` | HTTP/2 + protobuf | Low-latency services, Rust gRPC client | Server-streaming `QueryPage`, one JSON page per frame | Bearer metadata; TLS session binding; currently requires the object-security path |
| gRPC SQL | `/cognivium.query.v1.SqlService/Execute` | HTTP/2 + protobuf | Services needing unary SQL | Single bounded request/response, no continuation | Same authorization and deadline as HTTP SQL; `sql` feature |
| Embedded Rust | `cogniviumdb::Database` and `src/api` router constructors | In-process calls | Co-located integration, custom runtime, tests | Native Engine query/page; `query_sql` returns Arrow data | Caller directly controls `DatabaseConfig`, authorizer, readiness, and TLS injection |
| C ABI | `crates/ffi` exported symbols and `cogniviumdb.h` | JSON operation envelope + Arrow C Stream | C/C++ and other FFI hosts | `query_arrow` single stream, one batch per callback | ABI version, handle registry, optional security anchor and Bearer; panic boundary |
| Daemon | `cogniviumd serve` and subcommands | CLI/process + HTTP/gRPC listeners | Operations, containers, systemd | Service-time routes come from the router | Startup validation of authorization source, private files, TLS, and listen address |
| Five-language SDK | `crates/client`, `sdk/go`, `sdk/java`, `sdk/python`, `sdk/typescript` | Shared HTTP/JSON v1; Rust/Python also consume gRPC | Applications, services, tests | Explicit paging helpers; no automatic page-follow or retry | Protocol version, HTTPS default, TLS material contract, faithful errors |
| MCP stdio | `cognivium-mcp` | JSON-RPC-style stdio MCP frames | Agent hosts and orchestrators | Synchronous tool calls; read-only resources | Tool allowlist, environment-variable token, TLS/mTLS, private approvals |

### 2.3 Shared Wire Contract

Several access surfaces share the following wire rules so that languages and adapters do not diverge:

- **Protocol version**: the HTTP header is `x-cognivium-protocol-version`, currently `1`. Omitting
  the header uses the compatible default; a non-empty value other than `1` fails before
  authentication. Every HTTP response writes the current protocol version. gRPC query/SQL paths
  reject unsupported versions with `Unimplemented`.
- **Authentication**: a Bearer credential uses a single `Authorization` header. It must be 8 to
  16,384 token-safe ASCII bytes and use exactly the `Bearer ` prefix. Deletion governance additionally
  uses an independent `x-cognivium-approval-authorization` credential.
- **Request context**: optional `x-cognivium-purpose` and `x-cognivium-workspace` headers are each 1
  to 128 bytes and must match `[A-Za-z0-9._:-]+`; duplicate headers or invalid values fail closed.
  They enter the authorization context and context digest and cannot be reused across requests.
- **Error envelope**: a JSON error body contains `code`, `retryable`, `message`, `trace_id`, and
  `details`; a query failure may include a compact receipt of at most 32 KiB in
  `details.query_receipt_v1`. `trace_id` is a UUID v7.
- **Idempotency and paging**: write operations require a stable caller-supplied `Idempotency-Key`;
  reads reject meaningless idempotency keys. Paged responses return an opaque `continuation` that
  must be returned unchanged. Completion is determined by `complete` or the corresponding page
  protocol's terminal field, not by empty rows. An expired cursor returns `409` with an explicit code.
- **Caching and sensitive data**: `401`/`403`, authorization-provider-unavailable, query-page, SQL,
  and gRPC responses use `Cache-Control: no-store`; `401` carries `WWW-Authenticate: Bearer`.
  SDK `Debug`/string representations, errors, and logs do not print Bearer values, request bodies,
  private keys, or certificate contents.

### 2.4 Dependency Direction and Extension SPIs

Dependencies remain one-directional: HTTP/gRPC/daemon depend on Engine, the authorization SPI, and
TLS transport; `cognivium-client` depends only on the shared contract and its own transport, not on
server-internal modules; MCP depends on `cognivium-client` and not directly on database storage; the
C ABI calls Engine and API authorization functions in-process rather than looping through HTTP.

The main extension points are:

- **`AuthorizationProvider`**: defines request authorization, policy generation, query identity
  epoch, dual-principal authorization, availability, metrics, and observations. `SharedAuthorizer`
  allows an implementation to be swapped/reloaded at runtime and exposes provider unavailability as
  an observable failure.
- **`Transport` (Rust client)**: allows tests or controlled runtime proxies to inject a custom
  transport. The server likewise binds request security context to `TransportSession`, TLS identity,
  and data-query witness. A custom transport does not bypass response byte limits, protocol-header
  checks, or envelope parsing.
- **Router constructors and `RouterRuntimeSecurity`**: embedded integrations can choose a plain
  router, readiness-gated router, TLS-transport router, or router with authorizer and object-security
  controls, composing runtime security gates without changing route implementations.

---

## 3. HTTP/JSON v1 API: Routes, Request Context, and Error Envelope

### 3.1 Router Construction and Middleware Order

The HTTP service is constructed with Axum. Public constructors progress from `router` and
`router_with_authorizer` to variants with readiness, TLS transport, and object-security controls,
ultimately attaching all routes to a shared `AppState`. Middleware runs from outside to inside:

1. `protocol_version`: checks `x-cognivium-protocol-version` and decides whether to continue; every
   response receives the current version header.
2. `TraceLayer::new_for_http()`: emits HTTP-layer tracing.
3. `CatchPanicLayer::new()`: converts handler panics into server errors rather than crashing the
   connection task directly.
4. `DefaultBodyLimit::max(max_body_bytes)`: enforces a hard request-body limit; `cogniviumd`
   defaults to 2 MiB, while the hook-trust rotation route applies its own smaller dedicated limit.
5. Route handlers and extractors: authentication, context validation, deadline/page/resource
   budgets, Engine calls, and response encoding.

`/health/live` only indicates process liveness. `/health/ready` additionally checks database
readiness, the external generation gate, authorizer availability, object-security tenant state, and
TLS transport availability, returning `503` with `not_ready` when any check fails.
`/health/security` requires a `metrics.read` credential and checks security state for the current
tenant. `/metrics` also requires `metrics.read` and returns database, authorization, and transport
snapshots.

### 3.2 Route Families and Resource Domains

Routes are organized by business resource domain. The OpenAPI 3.1.0 document gives complete
request/response contracts, header fields, and error structures. Major route families include:

| Route family | Representative paths | Capability domain | Notes |
|---|---|---|---|
| Knowledge and observations | `/v1/knowledge/external-observations`, promotions, contradictions | knowledge | Observation writes, promotion, contradiction and resolution; writes require idempotency keys |
| Schema and semantics | `/v1/schema/*`, `/v1/semantic/*`, `/v1/projections/*` | schema / semantic | Context, ShapeSet, Ontology, ProjectionSet registration/activation/build, semantic document processing, export, graph query, and paged reads |
| Resources and deletion | `/v1/resources*`, `/v1/resources/deletions/*` | resource / deletion | Resource writes, search, retained-artifact cleanup, deletion records, and dual-approval holds |
| Agent Memory | `/v1/memories*`, `/v1/memory-feedback*`, `/v1/memory-consolidations*` | memory | Memory read/write/search, feedback, review, adjudication, consolidation, and cleanup |
| Provenance and events | `/v1/provenance/*`, `/v1/execution-receipts/*`, `/v1/events/outbox*` | provenance / receipt / event | Provenance references, execution receipts, transactional outbox read and acknowledgment |
| Query and retrieval | `/v1/query`, `/v1/query/pages`, `/v1/retrieval/graph-rag`, `/v1/graph/analytics` | query / retrieval / semantic | Query language, paged query, GraphRAG, and graph analytics; paging is protected by the query witness |
| Index and audit | `/v1/indexes/*`, `/v1/audit*` | index / audit | Index generation build, activation, rollback, reclamation, health; query audit and query-audit paging |
| Platform governance | `/v1/security/hook-trust/rotate`, replication and retention routes | security / replication / retention | Hook-trust rotation, replication read/write, retention generations, catch-up, reclamation, scrub, and activation/rollback |
| Optional SQL | `/v1/query/sql` | query (+ retrieval/semantic) | Enabled only with the `sql` feature; same query authorization boundary, with extra inputs requiring corresponding capabilities |

Each route declares an exact `Action` in its extractor rather than checking only whether the caller is
logged in. This lets read-only analytics, writes, index management, audit reads, deletion governance,
and retention management within one tenant use different capability sets, while resource-domain
checks prevent cross-domain impersonation.

### 3.3 Request Security Context and Authorization Pipeline

`Action` defines 30 stable capability strings: `metrics.read`, `knowledge.read/write/manage`,
`schema.read/manage`, `semantic.read/write`, `resource.read/write/manage`, `memory.read/write/manage`,
`provenance.read/write`, `receipt.read/write`, `event.read/ack`, `query.execute`, `retrieval.execute`,
`index.read/manage`, `audit.read`, `deletion.govern`, `knowledge.manage`, `replication.read`, and
`retention.read/manage`, `security.policy.manage`. Retention-management actions require the tenant
to be `system`.

When a request reaches a handler, the authorization extractor runs in this order:

1. Parse the unique Bearer credential from the explicit `Authorization` header, rejecting values
   that are missing, duplicated, or not token-safe ASCII.
2. Read optional context from `x-cognivium-purpose` and `x-cognivium-workspace`, rejecting
   duplicates or invalid characters.
3. Build a `RequestSecurityContext` for the current action, determine the resource domain, and pass
   the request to `authorizer.authorize(...)`.
4. Produce an `AuthorizedPrincipal` containing tenant, subject, effective capability bitmap, policy
   generation, context digest, optional credential expiry, and bound transport-session identity. The
   context digest binds the database identity, authorizer generation, mTLS/SPIFFE identity, TLS leaf
   fingerprint, and related elements, so the same Bearer cannot be reused across databases or
   transport sessions.
5. Complete authorization before reading the request body. Handlers parse JSON or protobuf only
   afterward, so unauthorized requests do not trigger business parsing or large allocations.

When object security is enabled, the query path takes a stricter data-query identity bridge.
`authorize_data_query` converts the original credential into a `SecurityQueryPrincipal` with a
lifecycle witness, tightening the deadline to the earliest of credential expiry, TLS session, and
request budget. Query-page continuation and gRPC stream production, DATA-frame handoff, and
cancellation all re-check that witness; credential expiry, authorizer generation changes, transport
session changes, or query-identity digest mismatches fail closed.

Deletion-governance routes use a dual-principal extractor: the primary Bearer comes from
`Authorization`, and the approval Bearer comes from `x-cognivium-approval-authorization`. They must
belong to the same tenant, have different subjects, and share the same policy generation, and must
pass `authorize_pair` under one authorizer snapshot. Any violation returns `403`. When the
authorizer is unavailable, the route returns `AUTHORIZATION_PROVIDER_UNAVAILABLE` with `no-store`
rather than degrading to allow.

```mermaid
sequenceDiagram
    participant Caller as Caller
    participant Transport as TLS/mTLS transport
    participant Version as Protocol-version middleware
    participant Auth as Authorization and security context
    participant Handler as Route handler
    participant Engine as Engine/governance
    participant Sink as Response and audit
    Caller->>Transport: Request + Bearer + optional context headers
    Transport->>Version: Decrypted HTTP/2 or HTTP/1.1 request
    Version->>Version: Validate protocol-version header
    alt Unsupported version
      Version-->>Caller: 400 UNSUPPORTED_PROTOCOL_VERSION or gRPC Unimplemented
    else Valid version
      Version->>Auth: Pass request headers
      Auth->>Auth: Parse Bearer, context, and policy snapshot
      alt Authentication or authorization failure
        Auth-->>Caller: 401/403 or gRPC UNAUTHENTICATED/PERMISSION_DENIED
      else Authorized
        Auth->>Handler: AuthorizedPrincipal + deadline + digest
        Handler->>Engine: Execute read, write, or query
        Engine-->>Handler: Result or error
        Handler->>Handler: Recheck readiness and witness
        Handler-->>Sink: Response, stream frames, metrics, no-store/audit
        Sink-->>Caller: JSON envelope or gRPC trailers
      end
    end
```

### 3.4 Error Envelope, Response Headers, and Idempotency

The HTTP error shape is fixed by `ApiError` and `ErrorEnvelope`:

```json
{
  "code": "CODED_CONFLICT_EXAMPLE",
  "retryable": false,
  "message": "human-readable bounded error",
  "trace_id": "0192f1d0-...-uuid-v7",
  "details": {
    "query_receipt_v1": "{...}"
  }
}
```

Status and code mapping follows consistent rules:

| Error class | HTTP status | `code` rule |
|---|---|---|
| Unauthenticated / forbidden | `401` / `403` | `UNAUTHORIZED` / `FORBIDDEN`; `401` carries `WWW-Authenticate: Bearer` |
| Not found | `404` | `NOT_FOUND` |
| Invalid input or serialization failure | `400` | `INVALID_REQUEST` |
| Conflict / already open / coded conflict | `409` | `CONFLICT` or a specific business code |
| Deadline exceeded | `408` | `DEADLINE_EXCEEDED` |
| Backpressure or resource shortage | `503` | Specific resource code (for example `QUERY_WIRE_MEMORY`) |
| Recovery required / unavailable | `503` | Specific recovery or security code |
| I/O, corruption, or incompatible format | `500` | `INTERNAL_ERROR` |

Only `Error::Backpressure` sets `retryable` to `true`; other errors are not mislabeled as "retry
later" even when the caller could correct the request. `401`, `403`, and authorization-provider
unavailable responses are marked `no-store` so proxies or shared caches do not retain failure
semantics. Query-page and SQL responses also use `no-store`, while maintaining content-length/size
limits and bounded backpressure in streaming bodies.

Write routes generally require `Idempotency-Key`. The server stores the key together with tenant,
operation, and request semantics; duplicate requests return the original result or produce an
explicit conflict. After a timeout, callers must recover with the same idempotency key and complete
request rather than generating a new key. Paging endpoints forbid idempotency keys. The
`query_receipt_v1` attached to a query failure is bounded diagnostic information, not a replacement
for the stable HTTP status and primary error code.

---

## 4. gRPC Streaming Queries, Restricted Read-Only SQL, and Flow Control

### 4.1 Protobuf Services and Message Contract

gRPC uses two separate protobuf services in package `cognivium.query.v1`:

```proto
service QueryService {
  rpc StreamPages(StreamPagesRequest) returns (stream QueryPage);
}

message StreamPagesRequest {
  bytes query_json = 1;
  uint32 page_rows = 2;
  enum Execution {
    EXECUTION_UNSPECIFIED = 0;
    MATERIALIZED = 1;
    STREAMING = 2;
    AUTO = 3;
  }
  Execution execution = 3;
}

message QueryPage {
  bytes page_json = 1;
}
```

`query_json` is the UTF-8 JSON request body of the v1 query language, encoded identically to HTTP
queries. `page_rows` uses the Engine default page size when zero. `execution` maps to the same
`Materialized`, `Streaming`, and `Auto` strategies as HTTP paging; `Unspecified` is rejected rather
than guessed. Response `page_json` is the same page JSON contract containing `complete`, optional
`total_rows`, rows, and an opaque continuation token.

`SqlService.Execute` declares unary `SqlRequest { bytes request_json = 1; }` to
`SqlResult { bytes result_json = 1; }`. Both fields carry the same JSON request and result structure
as `POST /v1/query/sql`, including column order, rows, scan statistics, and deadline semantics. The
server registers this service and its HTTP path only when built with the `sql` feature.

### 4.2 HTTP/2 Framing and Status Mapping

gRPC routes accept HTTP/2 only. `content-type` must be `application/grpc` or
`application/grpc+proto`; if `grpc-encoding` is present, only `identity` is allowed. Request bodies
use the standard gRPC five-byte prefix (compression flag 0 and four-byte message length) followed by
the protobuf payload; the length must match exactly. Responses use gRPC frames as well and always
set `Cache-Control: no-store`.

`grpc-timeout` allows a single value with `H/M/S/m/u/n` units and is combined with client and server
budgets by taking the earliest deadline. Every error is returned through HTTP/2 trailers in
`grpc-status`; internal error text is not directly placed in `grpc-message`. Only whitelisted
resource codes are exposed through `grpc-message`. Canonical mapping is:

| Internal error | gRPC status | Meaning |
|---|---|---|
| `Unauthorized` | `UNAUTHENTICATED` | Bearer missing, invalid, or expired |
| `Forbidden` | `PERMISSION_DENIED` | Insufficient capability, tenant/constraint failure, or object-security denial |
| `InvalidInput` / `Serialization` | `INVALID_ARGUMENT` | JSON/protobuf/frame format or parameter error |
| `DeadlineExceeded` | `DEADLINE_EXCEEDED` | Stream total, page-production, or client deadline exhausted |
| `NotFound` | `NOT_FOUND` | Target does not exist |
| Authorizer/object-security/readiness unavailable | `UNAVAILABLE` | Retry later or restore operationally |
| Backpressure and resource shortage | `RESOURCE_EXHAUSTED` | May include a whitelisted resource code |
| Conflict | `FAILED_PRECONDITION` | State or cursor precondition not satisfied |
| Unsupported protocol version or incompatible HTTP/2/content type | `UNIMPLEMENTED` | Rejected directly at transport |
| Internal I/O, corruption, or unexpected error | `INTERNAL` | Internal cause not exposed |

`StreamPages` currently requires the object-security-enabled path (otherwise it returns
`FAILED_PRECONDITION`), a TLS transport session, and the `query.execute` capability; under object
security it also requires `resource.read`. This reflects its purpose: exposing the governed,
re-verifiable paging engine as a gRPC stream, not as a shortcut around the security model.

### 4.3 Page Production, Frame Ownership, and Backpressure

`StreamPages` is implemented as a gated background page-production task plus an HTTP body stream:

- **Worker gate**: the server uses a global page-worker semaphore sized to half the available
  parallelism, capped at 16, so query streams do not occupy every execution thread. Each page is
  produced synchronously in `spawn_blocking`, after checking the total deadline and readiness.
- **Single-page queue**: each stream queues one page through an mpsc channel of capacity 1. The
  producer waits for the HTTP/2 layer to take the previous frame, turning client consumption speed
  into backpressure instead of buffering pages without bound.
- **Frame ownership**: each page builds a `FrameOwner` containing encoded bytes, a
  `MemoryReservation`, the wire witness, and the deadline. Only after readiness and the query witness
  pass does the data frame go to HTTP/2. If verification fails, the deadline expires, or the body is
  dropped, `PendingFrame` rolls back the page session and releases the reservation.
- **Authority-contention retry**: when object-policy, label, or security-health reads encounter
  authority-contention backpressure, the server retries up to 16 times with backoff from 1 to 8
  milliseconds and never beyond the total deadline. Other errors terminate immediately with the
  canonical status.
- **Continuation-session cleanup**: the producer tracks the latest and preceding continuation tokens;
  producing the next frame replaces the old token. Stream drop cancels the current and preceding page
  sessions so an abandoned stream cannot keep consuming query-page capacity.
- **Deadlines and completion**: the total deadline covers request parsing, frame production, worker
  permit acquisition, client consumption, and sending. A successful stream emits `grpc-status: 0`
  after the final page containing `complete`. Clients must observe both the page completion marker
  and final status `0` to treat the stream as successful.

This design keeps correctness and transport backpressure in the same ownership object: business data
cannot be copied away from its resource budget into an unbounded queue, and cancellation or disconnect
does not leave reusable page capability behind.

### 4.4 Restricted Read-Only SQL over HTTP and gRPC

SQL capability is enabled by the build-time `sql` feature. The HTTP route is `POST /v1/query/sql`,
and the gRPC route is `/cognivium.query.v1.SqlService/Execute`. Both reuse `QueryExecute` extractors
and `sql_route::prepare`; only input framing and response encoding differ.

Main constraints include:

- **Request limits**: `deadline_ms` is 1 to 30,000 milliseconds, `max_rows` is 1 to 10,000, and SQL
  text is limited to 16 KiB; the default `max_rows` is 1,000. Scan/candidate budgets such as
  `max_scan_rows` must be positive and are subject to Engine execution budgets.
- **Read-only boundary**: `COPY`, file I/O, `read_csv`, DDL, tenant switching, and unsupported session
  parameters are rejected. SQL can read only governed tables/views within the authenticated tenant
  and snapshot and cannot serve as arbitrary file access or a database-administration entry point.
- **Additional resource domains**: a request carrying `retrieval` also requires `retrieval.execute`;
  one carrying `graph` also requires `semantic.read`. The second authorization checks tenant, subject,
  and policy generation for consistency. With object security enabled, SQL accepts neither extra
  input and instead executes through the governed SQL path.
- **Authorization and memory reclamation**: HTTP and gRPC both re-check readiness and wire witness
  before response delivery. Encoded responses are charged to the query wire budget and released on
  drop or stream completion. Error and success responses use `no-store`; gRPC responses have no
  continuation and are not automatically retried.
- **gRPC unary semantics**: after reading the bounded request body, the server executes under the
  earliest `grpc-timeout`, service limit, and request `deadline_ms`, returning one complete bounded
  result and terminal trailers. If the request body or result exceeds limits, it returns
  `RESOURCE_EXHAUSTED` or `INVALID_ARGUMENT` rather than truncating to an apparently successful
  partial result.

Embedded callers can use the same SQL capability through
`Arc<Database>::query_sql(tenant, &request).await`, returning an Arrow-backed `SqlResponse` with
`SchemaRef` and `RecordBatch` values; the HTTP/gRPC JSON wire format is encoded from the same result.

---

## 5. Embedded Rust API and C ABI

### 5.1 Embedded Rust API

In-process integration uses `cogniviumdb::Database` directly. `DatabaseConfig` describes the data
directory, access mode, storage parameters, and replication/retention settings. `Database::open`,
`open_with_runtime`, and `open_encrypted` create or open a database and bind it to a runtime. After
opening, callers can use Engine methods for observations, Claims, Resources, Memory, semantics,
indexes, and other operations, obtain `metrics` snapshots, and call `verify`, `backup`, `checkpoint`,
and `checkpoint_range` for maintenance.

The root crate's `src/lib.rs` declares `#![forbid(unsafe_code)]`: the embedded upper-layer API itself
contains no unsafe code and re-exports Engine, resource-budget, index/semantic, security, and
retention APIs. Embedded scenarios that need HTTP/gRPC service can use `api::router`,
`api::router_with_authorizer`, constructors with readiness/transport/object-security, and
`HotRouter`/`RouterRuntimeSecurity`. These constructors do not duplicate business logic; they bind
the same Engine to the router.

The embedding caller owns process-level lifecycle: the deployment environment must configure the
data directory, private-file permissions, authorizer availability, readiness gates, and TLS
listener correctly; `Arc<Database>` references and query-page sessions must be released on
cancellation or shutdown. Encrypted databases should use the encrypted open path and metric types
rather than bypassing the wrapper to read files directly.

### 5.2 C ABI Version, Exports, and Handle Model

The C ABI is defined in `crates/ffi/include/cogniviumdb.h`; the current version encoding is v1.9
(major 1, minor 9). Stable exports include `cognivium_abi_version`, `cognivium_v1_open`,
`cognivium_v1_close`, `cognivium_v1_execute_json`, `cognivium_v1_refresh_security`,
`cognivium_v1_query_arrow`, and `cognivium_v1_buffer_free`. The header also embeds the Arrow C Data
and C Stream interface structures so callers do not need Rust types.

Core model:

- **Handles**: `CogniviumHandle` is a non-zero, monotonically increasing, never-reused 64-bit
  registry identifier. A successful `open` returns a handle and an empty error; failure returns
  `handle_out = 0` and bounded UTF-8 JSON error. The registry retains at most 4,096 handles.
  `close` removes the handle and makes later operations return `INVALID_HANDLE`; in-flight operations
  that already acquired a database reference may finish.
- **Buffers**: `CogniviumBuffer` contains a data pointer, length, and `allocation_id`. Callers must
  call `cognivium_v1_buffer_free` exactly once for each non-empty output; the structure is zeroed
  after release. At most 65,536 output buffers and 512 MiB of retained output may exist globally;
  `RESOURCE_EXHAUSTED` asks the caller to reduce concurrency or release old buffers first.
- **Input/output limits**: open config 64 KiB; single execute input 16 MiB; single result 64 MiB;
  process-wide in-flight input budget 256 MiB. Input is copied into a zeroizing `OwnedInput` before
  parsing, avoiding retention of caller pointers or uncleared capacity.
- **Status codes**: `OK=0`, `INVALID_ARGUMENT=1`, `INVALID_HANDLE=2`, `INVALID_OPERATION=3`,
  `DATABASE_ERROR=4`, `INVALID_BUFFER=5`, `INTERNAL_ERROR=6`, `RESOURCE_EXHAUSTED=7`, and
  `PANIC=255`. Every exported function wraps its work in `catch_unwind`; production builds use
  `panic=abort`, so panics do not unwind across the C boundary.

`cognivium_v1_execute_json` uses one operation envelope:
`{"tenant":"...","idempotency_key":"...","request":{...}}`, returning complete JSON success or error
according to `operation` and never a borrowed database view. Operation IDs 1 through 28 cover query,
ingest, GraphRAG, answer verification, Resource CRUD/search, Memory CRUD/list/search/reap, outbox/ack,
deletion record and hold, Memory feedback/review/adjudication/consolidation, and related operations.
v1.9 appends feedback adjudication and read operations at 26 through 28 while preserving the numeric
values and semantics of 1 through 25. Mutation operations require an idempotency key.

### 5.3 Operation Dispatch and Security Session

FFI `dispatch` converts operations into Engine calls and shares the single business rules used by
the Rust API, HTTP, and gRPC. Security behavior is layered by configuration:

- **Plain database open**: basic Resource/Memory reads and writes execute using the envelope supplied
  by the caller. When `security_anchor_control_file` is not configured, object-security write
  governance is not enabled.
- **Open with a security anchor**: `api_keys` and an absolute `security_anchor_control_file` in the
  `open` config must be supplied together. Operations 5 and 7 (Resource upsert/delete) then require
  `initiator_bearer_token` and accept optional `purpose` and `workspace`; other governed operations
  authenticate through Bearer fields in the envelope.
- **Feedback and deletion governance**: Memory feedback/consolidation mutations require an initiator
  Bearer; deletion-hold establish/release require both `initiator_bearer_token` and
  `approval_bearer_token`, with Engine and API authorization applying the same dual-principal,
  same-tenant, distinct-subject, same-policy-generation checks as HTTP routes. Subject, tenant,
  authority, and policy generation are derived from credentials and session, and body privilege
  escalation fields are not accepted.
- **Security refresh**: `cognivium_v1_refresh_security` serializes calls for one handle without
  holding the global registry lock and returns bounded JSON including `refresh_interval_ms`. Hosts
  must refresh by that interval; stale or failed authorization sources reject authenticated writes.
  A security handle is refreshed once before it is returned from open, and open fails if that refresh
  fails.

The C ABI does not use an HTTP loopback and does not expose Rust traits to C. It is suitable for
embedding in an existing host process or another language's FFI layer, provided the caller obeys
pointer, buffer, concurrent-callback, and close-order rules.

### 5.4 Arrow C Stream and C Boundary Constraints

`cognivium_v1_query_arrow` opens an authenticated Arrow C Stream. Its input is a bounded JSON object
containing `initiator_bearer_token`, `request` (a `QueryRequest`), optional `purpose`/`workspace`,
`page_rows`, and `execution`; it is available only on a security handle configured with a security
anchor control file. The stream has one total request deadline of 1 to 30,000 milliseconds. Every
`get_next` reauthenticates the original Bearer and returns at most one governed batch.

Boundary rules include:

- `stream_out` and `error_out` must be non-overlapping writable storage. On success the caller must
  invoke `stream.release` exactly once.
- Every returned `ArrowArray` must be released independently, even after `stream.release` or
  `cognivium_v1_close`; callers must not copy or modify Arrow structures.
- Callbacks and `release` for one stream must be serialized; database close may run concurrently.
  `get_last_error` returns a stable code valid until the next callback or release.
- The Arrow C Stream delivers result type information and batches through the Arrow C Data
  Interface, suitable for zero-copy-style consumption by analytical hosts. Security and deadline
  checks still run per batch, so a slow or non-consuming host cannot skip authorization or retain
  results without bound.

Current ABI boundaries still have clear gaps: not every management operation is exported through the
C ABI; package signing, cross-version consumer fixtures, Valgrind, and long ABI soak remain open.
`scripts/check-client-abi.sh` covers Rust tests, C11/C++17 headers, shared/static linking, the symbol
allowlist, and ASan/UBSan; local records do not treat an unexecuted LSan run as a passing leak scan.

---

## 6. `cogniviumd` Daemon and Operational Commands

### 6.1 Subcommands and Operational Responsibilities

`cogniviumd` is a single binary providing both database service and offline operational/administrative
entry points. Major subcommands are grouped by responsibility:

| Category | Subcommands | Responsibility |
|---|---|---|
| Serving | `serve`, `serve-encrypted`, `serve-encrypted-multi` | Ordinary service, encrypted health/authenticated operational metrics only, and bounded static catalog of isolated encrypted databases |
| Encrypted operations | `checkpoint-encrypted`, `audit-encrypted-key-dependencies` | Create/refresh encrypted history checkpoints and audit local historical-key dependencies |
| Security and trust | `security-anchor`, `hook-trust` | Local host policy/independent-anchor administration and hook-trust snapshot migration/rotation planning |
| Backup and recovery | `verify-backup`, `restore`, `migrate`, `replica-seed` | Read-only backup verification, restore to a new directory, migrate supported formats, copy verified physical backup into a replica generation |
| Storage maintenance | `verify`, `backup`, `checkpoint`, `checkpoint-range` | Integrity checks, physical backup, checkpointing, and half-open storage-key range relocation |

Offline commands generally take `--data-dir`/`--directory`/`--source`/`--output` and reject overwriting
an existing target; `restore`/`migrate`/`replica-seed` require an explicit source and new output
directory to prevent accidental overwrite. `verify-backup` only checks backup file integrity and does
not open or repair the verified database. `checkpoint-range` uses a half-open storage-key range and
commit watermark for partitioned maintenance while preserving the global WAL anchor.

### 6.2 `serve` Startup Configuration and Validation

`serve` defaults to listening on the IPv4 loopback interface at port 8080, uses `./data` as the default data directory, and
defaults to a 2 MiB request-body limit. Startup requires **exactly one** of these four authorization
sources:

- `--api-keys` or `COGNIVIUM_API_KEYS`;
- `--api-keys-file` or `COGNIVIUM_API_KEYS_FILE`;
- `--signed-token-trust-file` or `COGNIVIUM_SIGNED_TOKEN_TRUST_FILE`;
- `--oidc-authorization-file` or `COGNIVIUM_OIDC_AUTHORIZATION_FILE`.

Multiple or missing sources fail during argument parsing. API-key files must be absolute,
non-symlink regular private files with Unix permissions exactly `0400` or `0600`; static key files
are capped at 8 MiB, while signed-token trust files use strict JSON and are capped at 1 MiB.
Authorization files and TLS materials undergo initial validation before opening the database or
listening, preventing a misconfigured service from accepting external connections.

Other key options include:

- `--security-anchor-control-file`: optional independent object-security anchor control file; it
  works with authorization source and runtime security gates to determine object-security enablement.
- `--api-keys-reload-interval-ms` or `--authorization-reload-interval-ms`: authorization reload
  interval, 250 to 300,000 milliseconds; the two options are mutually exclusive.
- `--max-body-bytes`: hard HTTP request-body limit; `--index-maintenance-interval-ms`: index
  maintenance period.
- Replication options: `--access-mode` is `read-write` or `read-only-replica`; `--managed-replica`
  is allowed only with `read-only-replica`; `--replica-scrub` requires a managed replica;
  `--replica-refresh-interval-ms` ranges from 100 to 300,000 milliseconds; the reclaim interval is
  zero (disabled) or 1,000 to 86,400,000 milliseconds, and the generations-per-reclaim limit is 1 to
  256.
- TLS and storage options come from flattened `TlsOptions` and `StorageTuning`; the TLS reload
  interval is likewise limited to 250 to 300,000 milliseconds and is distinct from authorization
  reload options.

`serve`'s `Debug` representation and logs redact credentials and encrypted profile paths. Argument
parsing tests also verify that error/debug output does not carry static keys or sensitive paths.

### 6.3 Runtime Tasks and Graceful Shutdown

In addition to the HTTP/gRPC listener, the service starts configured maintenance tasks: index
maintenance, managed-replica refresh and low-frequency reclamation, object-security anchor runtime,
authorization-source reload, and TLS-material reload. Both authorization and TLS reload replace
controlled snapshots rather than reading files on each request's hot path. The TLS listener uses a
reloadable controller to hold the current certificate/key and optional client CA, and generates a
`TransportSession` with a generation and mTLS/SPIFFE identity for each connection; that session then
participates in authorization context-digest computation.

Logging uses JSON events with the `QuerySafeJson` formatter, avoiding direct logging of sensitive
request fields. On SIGTERM or Ctrl-C, the daemon shuts down gracefully: it stops accepting new
requests, cancels/drains controlled runtime tasks, closes listeners, and releases database and TLS
resources. For clients, connection close, in-flight stream cancellation, and unfinished durable
writes must be recovered according to their protocol and idempotency-key semantics, without assuming
the server committed or rolled back an unknown result.

### 6.4 Common Operational Examples

The commands below show the minimal shape of a normal deployment. Production must use TLS/mTLS,
private-permission files, a dedicated system user, and scoped credentials.

```bash
# Start a local ordinary service (controlled local environments only)
cogniviumd serve \
  --data-dir /srv/cognivium/data \
  --api-keys-file /run/secrets/cognivium-api-keys \
  --api-keys-reload-interval-ms 1000

# Liveness and readiness checks
curl -4 http://localhost:8080/health/live
curl -4 http://localhost:8080/health/ready

# Backup, verify, and restore
cogniviumd backup --data-dir /srv/cognivium/data --output /srv/cognivium/backup
cogniviumd verify-backup --directory /srv/cognivium/backup
cogniviumd restore --source /srv/cognivium/backup --output /srv/cognivium/restored
```

`verify`, `checkpoint`, `checkpoint-range`, `replica-seed`, `serve-encrypted`, and
`serve-encrypted-multi` each have their own required arguments and boundary restrictions; consult
`cogniviumd <command> --help` and the corresponding deployment documents. Production services should
not expose plaintext HTTP on non-loopback addresses; `--api-keys` on the command line is also
unsuitable for long-lived visibility in process lists, so prefer permission-restricted files or
environment/file injection through an orchestrator or secret manager.

---

## 7. Five-Language SDKs and Cross-Language Contract

### 7.1 Shared Contract and Language Implementations

The SDK layer provides five implementations of the same HTTP/JSON v1 contract: the Rust client in
`crates/client` (crate name `cognivium-client`), Go 1.22, Java 8 using standard libraries and a
Java 8 compile target, Python 3.10+, and TypeScript on Node.js 20+. They share the following behavior:

- Send and validate `X-Cognivium-Protocol-Version: 1`; a missing or mismatched response version is a
  protocol error.
- Allow HTTPS only by default, forbid redirects, and do not auto-retry non-idempotent calls; request,
  response, connect, and total deadlines have hard limits.
- Permit loopback HTTP only when the caller explicitly enables it; options such as
  `allow_insecure_loopback` do not allow non-loopback hosts.
- Share `sdk/contract` fixtures for path escaping, error envelope, unknown-field preservation,
  claim/write terminal states, SQL, schema/semantic paging, retention management, and the C ABI
  manifest. Each language verifies wire format and boundaries against the same Golden fixtures.
- Never put Bearer tokens, `Authorization` values, or request bodies into SDK object string
  representations, debug output, or error text.

The Rust client also provides low-level `execute`/`execute_with_context`/`execute_binary` and
high-level helpers. Other languages expose idiomatic client classes/modules and synchronous or
asynchronous APIs (Python offers both), while keeping endpoints and error semantics aligned.

### 7.2 Pagination and Typed Read Helpers

All five SDKs provide a `query_page`/`QueryPage` helper fixed to `POST /v1/query/pages` and never
sending an idempotency key. The first request contains `query`, optional `page_rows`, and optional
`execution`:

- `materialized` is the compatible default;
- `streaming` applies only to single Claim or Resource queries without relationships, aggregation,
  explicit sorting, or `EXPLAIN`;
- `auto` lets the server select a strategy safely before reading sources;
- continuations send only the opaque `continuation` and must not specify an execution strategy again.
  SDKs do not parse, log, or persist page capability across processes.

`complete` in the response is the termination criterion, not empty `rows`; an incomplete streaming
page may return `total_rows: null`. `409` with `QUERY_PAGE_EXPIRED` means TTL expiry, reclamation,
tenant change, or service-process change invalidated the session. The caller must restart the full
query and cannot concatenate old and new pages.

Beyond query paging, all five SDKs provide:

- **Schema catalog single-page reads**: generic single-page and four convenience methods for Context,
  ShapeSet, Ontology, and ProjectionSet. Callers pass the opaque `continuation` explicitly and keep
  the original `limit` and `maximum_output_bytes`. SDKs do not auto-follow pages or retry; `409` with
  `SCHEMA_PAGE_CURSOR` indicates a schema revision, process, or authorization-scope change.
- **Semantic derived and projection-row paging**: the first request may fix `snapshot_seq` or
  `generation`, and the response returns the server-frozen exact u64 selectors and opaque
  continuation. Continuations must keep the original `limit`, `maximum_examined`,
  `maximum_output_bytes`, and `deadline_ms`. Method names are `semantic_derived_page` /
  `projection_rows_page` in Rust/Python, `SemanticDerivedPage` / `ProjectionRowsPage` in Go,
  `semanticDerivedPage` / `projectionRowsPage` in Java, and lower-camel equivalents in TypeScript.
  `409` with `SEMANTIC_PAGE_CURSOR` is not automatically retried or switched to another generation.

All paging helpers preserve unknown fields and finite floating-point values, strictly validate the
closed envelope, resource/generation proofs, and bitemporal visibility, and issue only one bodyless
GET per method call (the server does not accept idempotency/approval headers on paged GETs). They do
not make consistency decisions on the caller's behalf.

### 7.3 Mutation, SQL, Index, and Retention Helpers

Mutation and governance helpers follow a "faithful mapping, explicit idempotency" rule:

- **Writes**: idempotent write operations require a caller-supplied stable original
  `Idempotency-Key` (1 to 64 bytes in the shared/service OpenAPI model); reads reject meaningless
  idempotency keys. SDKs do not generate a retry key or replay after timeout.
- **SQL**: `query_sql`/`QuerySQL`/`querySql` calls `POST /v1/query/sql`; request/response examples are
  in `sdk/contract/v1-sql.json`. Results preserve column order, duplicate rows, and nulls. Omit
  `snapshot_seq` to use the current snapshot, or supply `valid_time`, `max_rows`, `max_scan_rows`,
  and `deadline_ms`. Retrieval/graph inputs require the additional `retrieval.execute` or
  `semantic.read` capability; object-policy SQL does not accept those extra inputs.
- **Encrypted index lifecycle**: all five SDKs map the six bounded `serve-encrypted` endpoints
  verbatim: build, active read, exact read, activate, rollback, and reclaim. Reads require
  `index.read`; build/activate/rollback/reclaim require `index.manage`, the `system` tenant, and a
  caller-persisted original idempotency key. Index IDs are validated before network I/O and escaped as
  a single path segment; exact read rejects generation 0. KMS keys, encryption profiles, physical
  paths, and manifest digests are not exposed.
- **Retention management**: languages provide typed helpers for retention generation/health reads,
  register/build/fail, activation/rollback, scrub, reclamation, and catch-up. Large integers preserve
  exact u64 precision (TypeScript returns `bigint`, Java accepts `BigInteger`, Go uses `uint64`,
  Python uses exact `int`). Helpers do not auto-follow pages, refresh CAS, or extend deadlines. The
  area remains Partial overall and must not be presented as full retention-management completion.

### 7.4 Errors, Precision, and Verification Status

SDKs preserve HTTP status, protocol version, `trace_id`, error envelope, and optionally parsed
`details` for HTTP errors; unknown fields are preserved instead of silently dropped. The Rust gRPC
client exposes canonical status, retryable flag, and whitelisted resource codes through
`ClientError::GrpcServer`, without returning raw `grpc-message`, metadata, query text, or TLS
material. SDKs do not convert `409` or network timeouts into automatic retries; callers must decide
next steps based on stable idempotency keys and business preconditions.

Verification status must be read within scope: Rust, Go, Java, Python, and TypeScript contract,
boundary, and packaging gates pass within their declared slices; Python/TypeScript GraphRAG typed
full responses and learned-sparse provenance, signed hold E2E, and similar scenarios have dedicated
evidence. However, "some helpers are wired and passing" does not mean every success path and all
management endpoints have complete typed coverage. Package repository SBOM/signature publication,
long-term compatibility matrices, and cross-version verification remain open, so README marks
SDKs/C ABI/MCP/gRPC collectively as **Partial**.

---

## 8. `cognivium-mcp` Adapter, Tool Allowlist, and Approval Flow

### 8.1 Process Model and MCP Protocol Boundary

`cognivium-mcp` is a stdio MCP server. It does not open the database directory directly; it reuses
the Rust SDK to communicate with `cogniviumd` over the stable HTTP API. It requires clients to
support the MCP protocol revision `2026-07-28` `server/discover` call and per-request `_meta`
negotiation. The current exact tool schema from `tools/list` is authoritative; hosts must not guess
arguments.

Standard output is dedicated to protocol frames, while structured audit goes to standard error.
`StrictJsonLineReader` validates a complete frame before generic JSON decoding, rejecting duplicate
object fields (including Unicode-escaped equivalent keys), malformed JSON/UTF-8, and depth/node
limits. A normal stdin EOF means input half-close; the server drains already-submitted responses
within `COGNIVIUM_MCP_EOF_DRAIN_TIMEOUT_MS`. Read errors, oversized frames, or dropping the reader
cancel in-flight upstream futures immediately and release admission slots. Only stdio is currently
supported; remote transport remains disabled until authentication, Origin, proxy-trust, and
rate-limit gates are complete.

### 8.2 Tool Allowlist and Read-Only Resources

The default tools are all read-only and total five:

- `cognivium_query`: executes stable `/v1/query` requests;
- `cognivium_graph_rag`: executes GraphRAG retrieval;
- `cognivium_memory_search`: searches Agent Memory;
- `cognivium_memory_feedback_search`: bounded read of immutable feedback for fixed
  Memory/Claim/Evidence/QueryAnswer targets;
- `cognivium_semantic_export`: exports JSON-LD or N-Quads and returns full proof metadata.

Three read-only MCP resources aid startup diagnostics: `cognivium://server/capabilities`,
`cognivium://server/tool-schemas`, and `cognivium://server/health` (live readiness of the bound
database). Deployers pass a comma-separated exact allowlist through `--tools`; tools absent from the
allowlist do not appear in the capability catalog and are not executed.

Tools disabled by default and requiring explicit enablement include:

- **Write tools**: `cognivium_ingest`, `cognivium_memory_upsert`, `cognivium_memory_feedback_record`,
  `cognivium_memory_feedback_record_reviewed`, and `cognivium_memory_consolidate`. Every call requires
  a caller-generated stable `idempotency_key`; normal feedback needs `memory.write`, while reviewed
  feedback and consolidation need `memory.manage`. Subject and authority always come from the bound
  token, never from tool arguments.
- **Retention and audit management**: seven catch-up tools, retention generation read/register/build/
  fail/activate/rollback/scrub/reclaim, and `cognivium_query_audit_history`. These require the real
  `system` scope and corresponding `retention.read`, `retention.manage`, or `audit.read`; enabling a
  tool never grants read permission implicitly. The audit tool requires `expected_tenant` only to
  check the response tenant; `after_seq` and `through_seq` use canonical decimal strings, and it does
  not auto-retry or advance cursors. Scrub is a fresh read-only physical check that accepts no
  key/approval, caches or replays no success, and does not imply the backend stops when the client
  disconnects.
- **Deletion governance**: `cognivium_deletion_hold_establish` and
  `cognivium_deletion_hold_release`, which operate through the private dual-approval flow described
  in Section 8.4.

### 8.3 Limits, Backpressure, and Startup Checks

Tunable parameters are range-checked fail-closed at startup:

| Parameter/environment variable | Default | Range and semantics |
|---|---|---|
| `COGNIVIUM_MCP_REQUEST_TIMEOUT_MS` | 30,000 ms | Per-request upstream deadline |
| `COGNIVIUM_MCP_MAX_REQUEST_BYTES` | 4 MiB | Per-stdio-frame and upstream-request limit |
| `COGNIVIUM_MCP_MAX_RESULT_BYTES` | 1 MiB | Full tool-result limit, maximum 16 MiB |
| `COGNIVIUM_MCP_MAX_JSON_DEPTH` / `NODES` | 64 / 100,000 | Input JSON complexity limits; maxima 128 / 1,000,000 |
| `COGNIVIUM_MCP_EOF_DRAIN_TIMEOUT_MS` | 2,000 ms | Drain window for submitted requests after EOF, 1 to 5,000 ms |
| `COGNIVIUM_MCP_MAX_CONCURRENT_REQUESTS` | 32 | Hard admission for upstream-bound requests; no wait queue |
| `COGNIVIUM_MCP_MAX_CONCURRENT_APPROVAL_RESOLVES` | 8 | Separate approval-resolution admission, range 1 to 64 |

When request slots are full, a tool immediately returns retryable `SERVER_BUSY` and dynamic health
returns a protocol error; no waiting queue is created. Clients should retry with bounded backoff
rather than unbounded concurrent replay. Bearer tokens can be read only from the environment variable
named by `--token-env` (default `COGNIVIUM_API_TOKEN`), never from a command-line argument.
`--allow-insecure-loopback` permits loopback HTTP only; production must use HTTPS and may configure
the same four TLS/mTLS fields as the server.

`--check-config` validates basic configuration, credential environment variables, and TLS material
pairing/permissions without connecting, and prints no paths, certificates, or tokens.
`--list-capabilities` prints the effective non-secret capability manifest offline. All URLs must be
absolute origins without user-info, path, query, or fragment; loopback HTTP is accepted only under
the explicit switch.

### 8.4 Private Dual-Approval Flow

Establishing or releasing a deletion hold uses an independent dual-principal governance channel. The
model submits only the deletion ID, the original request object, and an opaque approval reference.
The primary Bearer comes from `COGNIVIUM_API_TOKEN`; the independent approval Bearer can come only
from an administrator-owned private grant file and must never appear in tool arguments, MCP `_meta`,
URLs, logs, or responses.

Administrators use the same production binary to generate a reference and request digest:

```bash
reference="$(cognivium-mcp --generate-approval-reference)"
request='{"source":"legal.case.v1","reason":"case-42","expected_revision":1,"expected_revision_commit_seq":8}'
digest="$(printf '%s\n' "${request}" | cognivium-mcp --digest-approval-request)"
```

They then write strict JSON at an absolute path (schema `cognivium.mcp-approval-grants.v1`) with
permissions `0400` or `0600`, not a symlink, at most 1 MiB and 1,024 grants. Each grant contains
`reference`, `tool`, `deletion_id`, `request_digest`, `not_before_unix_seconds`,
`expires_at_unix_seconds`, and `approval_bearer_token`; lifetime is capped at 3,600 seconds. The
grant file is read once at startup and is not hot-reloaded; replacing it requires a controlled
restart.

When governance tools are enabled, `--approval-grants-file` must also be supplied: every enabled
governance tool needs at least one grant, and the file must not contain grants for disabled tools.
Unknown references, mismatched tool/deletion ID/request digest, not-yet-valid or expired grants
return `APPROVAL_DENIED` without accessing the database; a full approval-resolve budget returns
retryable `APPROVAL_BUSY`. The same reference may retry only an identical request within validity;
final idempotency and conflicts are still decided by database revision CAS. MCP does not refresh
approval automatically or replay a different request.

---

## 9. Client Transport, TLS/mTLS, and Integration Examples

### 9.1 Rust HTTP Client and Transport SPI

The Rust SDK (`cognivium-client`) `ClientConfig::builder(base_url, bearer_token)` defaults to a 5
second connect timeout, 30 second request timeout, 16 MiB request and response limits, a 300 second
maximum timeout, and `User-Agent` `cognivium-rust/<version>`. The base URL must be an absolute origin
without user-info, path, query, or fragment; the Bearer must be 8 to 16,384 token-safe ASCII bytes.
TLS material is read and parsed when building the config, not on each request's hot path.

The default transport is based on reqwest/rustls: proxies, redirects, and compression decoding are
disabled; TLS 1.3 is fixed; a connection pool and bounded response reading are enabled. HTTP is
allowed only when `allow_insecure_loopback` is explicitly set and the host is `localhost` or the standard
IPv4 or IPv6 loopback address. Low-level `Client::execute`/`execute_with_context` constructs the path, protocol-version
header, authorization header, optional idempotency/approval headers, and purpose/workspace headers,
parses the response envelope, and enforces the response byte limit before parsing. `RequestOptions`
can carry `idempotency_key` and an approval Bearer; `RequestContext` normalizes purpose/workspace
before they enter transport.

The `Transport` trait provides the extension point
`execute(TransportRequest) -> TransportFuture<TransportResponse>` for test fixtures or controlled
proxies. `TransportHeader` displays sensitive headers as `[REDACTED]` in `Debug`; responses returned
by a custom transport are still subject to byte limits, protocol-version checks, and
`application/json` content-type validation. `execute_binary` serves controlled export paths that must
preserve binary output without applying JSON envelope parsing.

### 9.2 Shared TLS 1.3 / mTLS Material Contract

Rust, Go, Java, Python, TypeScript, and MCP share the same TLS/mTLS contract, with field mapping:

| Concept | Rust | Go | Java | Python | TypeScript |
|---|---|---|---|---|---|
| Server CA | `server_ca_file` | `ServerCAFile` | `serverCAFile` | `server_ca_file` | `serverCaFile` |
| Client certificate | `client_certificate_file` | `ClientCertificateFile` | `clientCertificateFile` | `client_certificate_file` | `clientCertificateFile` |
| Client private key | `client_private_key_file` | `ClientPrivateKeyFile` | `clientPrivateKeyFile` | `client_private_key_file` | `clientPrivateKeyFile` |
| Server name | `server_name` | `ServerName` | `serverName` | `server_name` | `serverName` |

All paths must be absolute, non-symlink regular files with Unix permissions exactly `0400` or `0600`.
CA, certificate-chain, and private-key limits are 4 MiB, 1 MiB, and 64 KiB respectively, with fixed
limits on certificate count and chain length. The server CA may be configured alone; client
certificate and private key must appear as a pair. If any TLS field is set, `server_name` must be
present and exactly match the canonical base URL host. An explicit CA trusts only that bundle and
replaces platform roots; default transport fixes TLS 1.3, offers no skip-verification, arbitrary SNI
override, or certificate-identity header, and makes TLS material mutually exclusive with an injected
custom transport.

Material is loaded into a TLS context/Agent when constructing the client. Rotate by atomically
replacing files and rebuilding the client, or by controlled restart for MCP; reading/parsing
certificates on the request hot path is forbidden. On the server side, `ReloadableTls` handles the
listener, and reload produces new transport-session generations. The authorization context digest
binds session identity so old connections cannot execute with a new policy identity.
`scripts/test-client-mtls-e2e.sh` has verified real CA/certificate, mTLS, and MCP transport in a
local x86-64 production combination; native ARM64, connection scale, and soak verification still
need separate work.

### 9.3 gRPC Consumer and Flow-Control Constraints

The `cognivium-client` `GrpcQueryClient` is a public production async consumer, not a test-only tonic
adapter. It connects only to `ClientConfig`'s canonical HTTPS origin and requires explicit CA, client
certificate, PKCS#8 private key, exact `server_name`, TLS 1.3, and ALPN `h2`. It rejects loopback
HTTP, custom `Transport`, proxies, compression, HTTP/1 fallback, transparent retries, and hedging.

Each client reuses one bounded HTTP/2 session and calls only
`/cognivium.query.v1.QueryService/StreamPages`. The default concurrent-stream limit is 32 and can be
configured from 1 to 128; each stream queues only one page for the caller, the transport receive
window is fixed at 64 KiB, and per-page, cumulative page/row/byte, and total-deadline limits apply.
The `complete` page plus final `grpc-status: 0` together form the success terminal state. Callers
ending early should call `close().await`; normal process shutdown should await
`GrpcQueryClient::close().await`. Drop only performs non-blocking cancellation.
`GrpcQueryPage::application_wire_bytes()` returns the exact byte count of the five-byte gRPC header,
protobuf envelope, and JSON page for that page, explicitly excluding HTTP/2 framing, HPACK, TLS,
TCP/IP, or link-layer overhead; it must not be presented as a physical network count.

`GrpcQueryClient` exposes canonical gRPC status, retryable flag, and resource code through
`ClientError::GrpcServer`, without returning raw `grpc-message`, metadata, query, or TLS material.
Python with `cogniviumdb[grpc]` provides synchronous `GrpcQueryClient` and asynchronous
`AsyncGrpcQueryClient` for unary `query_sql`; other languages can generate standard stubs from
`proto/cognivium/query/v1/sql.proto` and carry Bearer metadata using the same JSON request/result
contract.

### 9.4 Integration Examples and Deployment Pattern

HTTP calls should explicitly send the protocol version, Bearer, and required context headers:

```bash
curl -sS https://db.example.org:8443/v1/query \
  -H 'X-Cognivium-Protocol-Version: 1' \
  -H "Authorization: Bearer ${COGNIVIUM_API_TOKEN}" \
  -H 'Content-Type: application/json' \
  -H 'x-cognivium-purpose: research' \
  -H 'x-cognivium-workspace: space-a' \
  --data '{"cypher":"MATCH (r:Resource) RETURN r.id ORDER BY r.id","max_rows":100,"deadline_ms":10000}'
```

Rust client TLS/mTLS configuration:

```rust
use std::time::Duration;
use cognivium_client::ClientConfig;

let config = ClientConfig::builder("https://db.example.org:8443", "replace-with-bearer")
    .request_timeout(Duration::from_secs(10))
    .server_ca_file("/run/secrets/cognivium/ca.pem")
    .client_certificate_file("/run/secrets/cognivium/client.pem")
    .client_private_key_file("/run/secrets/cognivium/client-key.pem")
    .server_name("db.example.org")
    .build()?;
```

MCP host configuration keeps the token in an environment variable rather than command arguments:

```json
{
  "command": "/opt/cognivium/bin/cognivium-mcp",
  "args": ["--base-url", "https://db.example.org:8443", "--tools", "cognivium_query"],
  "env": {
    "COGNIVIUM_API_TOKEN": "${COGNIVIUM_API_TOKEN}",
    "COGNIVIUM_MCP_SERVER_CA_FILE": "/run/secrets/cognivium/ca.pem",
    "COGNIVIUM_MCP_CLIENT_CERTIFICATE_FILE": "/run/secrets/cognivium/client.pem",
    "COGNIVIUM_MCP_CLIENT_PRIVATE_KEY_FILE": "/run/secrets/cognivium/client-key.pem",
    "COGNIVIUM_MCP_SERVER_NAME": "db.example.org"
  }
}
```

Production deployment should baseline on TLS 1.3/mTLS server listening, private-permission material,
scoped Bearer/authorization providers, on-demand SQL/routes, explicit tool allowlists, and independent
auditing. Do not simplify integration with loopback HTTP, plaintext public listeners, command-line
token exposure, or relaxed certificate verification.

---

## 10. Test Support, Current Status, and Open Gates

### 10.1 Test Layers and Specialized Scripts

Access and tooling tests are layered by protocol and risk rather than relying on a single smoke test:

- **HTTP router tests**: `src/api.rs` and its submodules cover protocol-version rejection, readiness
  gates, error envelope, authorization context, query wire-memory reclamation, page sessions and
  cancellation, object-security extractors, hook-trust limits, and write-route idempotency.
- **SQL and gRPC verification**: SQL tests verify rejection of file I/O/DDL/cross-tenant access,
  `no-store`, request/result budget reclamation, and secondary authorization across resource domains.
  gRPC tests verify HTTP/2/content-type, frame length, status mapping, stream backpressure, deadlines,
  frame ownership, and cancellation cleanup.
- **C ABI**: `scripts/check-client-abi.sh` runs Rust tests, C11/C++17 headers, shared/static linking,
  the symbol allowlist, and ASan/UBSan; current local records do not count an unrun LSan as a passing
  leak scan.
- **SDK and cross-language contract**: `scripts/check-client-sdk.sh`, per-language gRPC schema checks,
  and language build scripts verify shared fixtures, protocol headers, paging/retention/index helpers,
  error fidelity, and TLS parameter mapping.
- **MCP and TLS end-to-end**: `scripts/check-mcp-server.sh` covers strict stdio framing, tool
  allowlists, approval files, and limits; `scripts/test-client-mtls-e2e.sh` uses real CA/certificate/
  private-key material and production `cogniviumd` to verify TLS/mTLS combinations.
- **Documentation and schema checks**: `scripts/check-formal-docs.sh`, OpenAPI, and protobuf schema
  checks keep protocol documentation and interface manifests consistent. These checks prove that
  declarations and fixtures stay synchronized; they do not replace runtime acceptance.

### 10.2 Current Status of Each Access Surface

README explicitly labels the current stage **Production Preview — not GA and not a turnkey certified
production release**, and marks "SDKs / C ABI / MCP / gRPC" collectively as **Partial**. Broken down
by access surface:

| Access surface | Current status | Implemented scope and remaining work |
|---|---|---|
| HTTP/JSON v1 API | Implemented and in software verification scope | Routes, protocol header, authorization context, error envelope, paging, and operational endpoints exist; overall security/storage/retention remains subject to upper-layer Partial gates |
| gRPC query/SQL | Partial | Bounded `StreamPages` and optional unary SQL are implemented with specialized verification; sustained cgroup load, P50/P99, connection scale, and 24-hour soak production gates remain open |
| Embedded Rust / C ABI | Partial | Rust API is available; C ABI v1.9 covers 28 operations, Arrow C Stream, and security refresh, but full management exports, cross-version consumer fixtures, Valgrind, and long ABI soak are incomplete |
| Five-language SDKs | Partial | Shared contract, paging, SQL, index, retention helpers, and error fidelity pass within declared slices; complete typed responses, all management endpoints, long-term compatibility matrices, and package signing/SBOM/publication are not fully closed |
| MCP | Partial | stdio service, default read-only tools, allowlists, write tools, retention/audit tools, dual approval, and TLS/mTLS have implementations and specialized verification; remote transport remains disabled pending authentication, Origin, proxy-trust, and rate-limit gates |
| Daemon and operations | Partial | `serve`/encrypted serving, backup/restore, checkpointing, replication, and operational commands are available; complete encrypted/retention lifecycle, automatic failover, and whole-product production certification remain in progress |

These statuses describe the repository's current delivery boundary, not "a feature exists, therefore it
is production-ready." Passing specialized verification is valid only for its declared inputs, build,
and runtime environment.

### 10.3 Open Gates

Open gates relevant to the access and tooling layer include:

- **Complete SDK typed and management coverage**: some success paths, language helpers, and full
  management endpoints are not yet fully typed in every language. Shared fixtures and cross-language
  verification must continue expanding; a pass in one language is not sufficient.
- **Long-term compatibility and supply chain**: cross-version/cross-language compatibility matrices,
  crates.io and package-repository publication, package signing, SBOM, and independent supply-chain
  verification are not fully closed.
- **C ABI production completeness**: exports for all management operations, cross-version consumer
  fixtures, Valgrind/leak scanning, and long ABI soak remain open. ASan/UBSan and specific production
  E2E runs do not replace that evidence.
- **gRPC production performance and soak**: cgroup-constrained load, P50/P99, connection scale,
  resource reclamation, and 24-hour-plus soak evidence are required; current results cannot be
  generalized into performance guarantees for every deployment scale.
- **MCP remote transport**: only stdio is supported until authentication, Origin validation,
  proxy trust, and rate limiting are complete; remote mode is not a delivered capability.
- **Dual architecture and independent security audit**: native ARM64 runtime/performance/interchange
  evidence, real fault matrices, and an independent security audit remain to be completed. Existing
  x86-64 production combinations and cross-compilation do not substitute for each other.
- **Upper-layer data-path gates**: physical HDD certification, real power-loss/ENOSPC, 64-bit
  performance, and long-term stability are tracked in the Storage/Engine documents. Access-layer
  `no-store`, error-envelope, and resource-reclamation tests do not replace whole-product production
  certification.

### 10.4 Integration Recommendations and Conclusion

For the access and tooling layer, the recommended sequence is:

1. **Define the trust boundary first**: configure TLS 1.3/mTLS, private-permission files, a scoped
   authorization provider, and readiness gates on `cogniviumd`; disable loopback HTTP and
   command-line plaintext tokens in production.
2. **Choose access surfaces explicitly**: services use HTTP/JSON v1 or the Rust gRPC client,
   embedded hosts use the Rust API/C ABI, and agents use allowlisted MCP. Do not create a second path
   that bypasses authorization and budgets for the same business operation.
3. **Handle paging and retries by contract**: use `complete` to determine query completion, return
   continuations unchanged, and restart or terminate on `409`; writes reuse caller-generated
   idempotency keys and complete requests rather than automatically retrying unknown outcomes.
4. **Make operations part of deployment design**: monitor `/health/ready`, authenticated `/metrics`,
   `trace_id` in logs, and authorization/resource backpressure; rotate TLS by atomically replacing
   material and rebuilding clients or controlled-restarting MCP; run backup verification and storage
   maintenance regularly.

Overall, the access and tooling layer unifies multi-protocol, multi-language, and agent entry points
on one protocol version, request security context, authorization SPI, error model, and resource
boundary, and establishes a reproducible verification framework through HTTP, gRPC, C ABI, SDK, and
MCP scripts. The project remains in **Production Preview**: complete production certification for
these surfaces still requires the gates in Section 10.3, native dual-architecture evidence, long-soak
testing, and an independent security audit. This document describes only current code and contract
boundaries; until those gates close, scoped passes must not be extrapolated into whole-product
production readiness.
