# CogniviumDB TypeScript SDK

Node.js 20+ ESM client for CogniviumDB HTTP/JSON protocol v1 and governed gRPC query streaming.
The runtime has no third-party dependencies and uses platform transports with redirects and
automatic retries disabled.

```typescript
import { Client, ClientConfig } from "cogniviumdb";

const client = new Client(new ClientConfig({
  baseUrl: "https://db.example",
  bearerToken: process.env.COGNIVIUM_API_KEY!,
}));
const bundle = await client.graphRag({ query: "disk pressure", maxCandidates: 50 });
console.log(bundle.trace.sparseCandidates, bundle.trace.sparseIndexGeneration);
client.close();
```

For local development only, set `allowInsecureLoopback: true`. Mutations require an explicit
idempotency key. Query iteration is bounded by page, row and total-deadline limits.
GraphRAG responses are runtime-validated typed models; `bundle.raw` preserves unknown response
fields for forward compatibility.

## Governed gRPC query streaming

`GrpcQueryClient` uses Node's native HTTP/2 implementation and requires TLS 1.3 mutual
authentication. CA, certificate chain and private key must be separate absolute 0400/0600
regular files; symlinks and unstable file identities are rejected. The configured `serverName`
must exactly match the canonical base URL host.

```typescript
import { ClientConfig, GrpcQueryClient } from "cogniviumdb";

const config = new ClientConfig({
  baseUrl: "https://db.example:8443",
  bearerToken: process.env.COGNIVIUM_API_KEY!,
  serverCaFile: "/run/secrets/cognivium-ca.pem",
  clientCertificateFile: "/run/secrets/cognivium-client.pem",
  clientPrivateKeyFile: "/run/secrets/cognivium-client.key",
  serverName: "db.example",
});
const grpc = new GrpcQueryClient(config);
try {
  const stream = grpc.streamPages(
    { cypher: "MATCH (r:Resource) RETURN r.id ORDER BY r.id" },
    {
      purpose: "research",
      workspace: "workspace-a",
      pageRows: 256,
      maxPages: 100,
      maxRows: 100_000,
      maxStreamBytes: 16 * 1024 * 1024,
    },
  );
  try {
    for await (const page of stream) console.log(page.rows.length);
  } finally {
    stream.close();
  }
} finally {
  await grpc.close();
}
```

The method, authority scope and metadata names are fixed. Per-page and cumulative page/row/byte
limits apply before results are exposed; AbortSignal, deadline, parse failure and early iterator
exit send HTTP/2 cancellation. There is no proxy, compression, transparent retry or hedging.
`GrpcServerError` exposes only a canonical status, retryability and an optional whitelisted
capacity code; it discards server diagnostics. An uncertain query result must be resolved by the
application rather than automatically replayed because durable query audit may already exist.

## Encrypted index lifecycle

`buildIndexGeneration`, `activeIndexGeneration`, `indexGeneration`,
`activateIndexGeneration`, `rollbackIndexGeneration` and `reclaimIndexGenerations`
map directly to the six bounded `serve-encrypted` routes. Requests are snapshotted and
responses are runtime-validated with duplicate-safe, bounded exact JSON decoding; all
generation and counter fields are `bigint`. Mutation calls require the original
`idempotencyKey` and are never retried automatically. Reads require `index.read`;
mutations require `index.manage` with the server-enforced `system` tenant. The client
does not list generations, refresh CAS, select reclaim targets or expose KMS/profile/path
metadata. Convert individual `bigint` values before ordinary `JSON.stringify`.

All eleven Memory helpers also return runtime-validated models. Writes, deletion, feedback
submission and consolidation return `ManagedWriteResponse`; list returns readonly
`MemoryRecord[]`. Search, TTL, feedback and consolidation proof reads have named models:

```typescript
const result = await client.searchMemories({ agent_id: "agent-1" });
for (const memory of result.records) {
  console.log(memory.id, memory.version, memory.kind);
  if (memory.derivation !== null) console.log(memory.derivation.consolidationId);
}
```

Typed response fields use camelCase; request JSON and `raw` retain wire snake_case.
Feedback targets form a discriminated union on `targetType`. Missing/malformed declared
fields and unsafe integers raise `ProtocolError`, never silently lose integer precision.
Optional trace, derivation and cursors become `null` when absent. Each model's `raw` and
low-level `execute` preserve raw JSON; digest parsing is not cryptographic verification.
Other endpoints and request bodies retain their current JSON interfaces.

## Query audit history

With a credential authorized for `audit.read`, `queryAuditHistory` reads one bounded,
tenant-checked page of durable Query audit summaries. The response uses exact `bigint`
sequences and signed `bigint` timestamps. Keep the first response's `throughSeq` fixed
and pass `nextAfterSeq` explicitly; a non-null cursor may require one final empty read.

```typescript
const first = await client.queryAuditHistory({ maxRows: 16 }, "tenant-a");
if (first.nextAfterSeq !== null) {
  const next = await client.queryAuditHistory({
    throughSeq: first.throughSeq, afterSeq: first.nextAfterSeq, maxRows: 16,
  }, "tenant-a");
  console.log(next.entries.length);
}
```

The server derives the tenant from the credential. `expectedTenant` only checks the
response; the SDK does not automatically advance, retry, or verify the WAL signature.

`maxCandidates` limits returned candidates. The independent `maxIndexWork` option defaults
to 1,000,000 and accepts 1 through 100,000,000. It is shared by sparse, fulltext, vector and
graph index searches, excluding model inference and authority fallback. Existing server-side
stage I/O and deadline limits still apply.

## Retention administrative reads

### Bounded catch-up sessions

`catchUpRetentionGeneration`, `retentionCatchUpStatus`, `advanceRetentionCatchUpSession`,
`activateRetentionCatchUpSession`, `rollbackRetentionCatchUpSession`,
`refreshRetentionCatchUpSession` and `cancelRetentionCatchUpSession` require a dedicated
system credential with `retention.manage`. For an already Ready/Active/Retired generation:

```typescript
const original = { generation: 1n, limits: { maximumTailCommits: 16 } };
const prepared = await client.catchUpRetentionGeneration(original);
const locator = { session: prepared.session };
const advanced = await client.advanceRetentionCatchUpSession(locator);
const released = await client.cancelRetentionCatchUpSession(locator);
```

Closed readonly requests are snapshotted before await; observations and envelopes are
frozen, with exact bigint u64 fields. Resource budgets require bigint; deadlineMs and
maximumTailCommits are bounded numbers. Do not pass unsafe Number values or log session.
The server owns one original finite deadline (30 seconds by default) and cumulative
budget: no renewal, refill, hidden retry or automatic cancellation on client close.
Only durable switches require `{ idempotencyKey }` and explicit `expectedActive` in
the request (null is valid only for activate). Save original generation, complete initial
limits, CAS, key and scope semantics before dispatch. An uncertain result is explicitly
confirmed through ordinary activate/rollback with those parameters; that call can complete
a not-yet-committed operation, not merely read status. Do not replace the key or reuse a
consumed session. Cancellation cannot undo an already-dispatched commit. Unknown/consumed/
expired/server-restarted locators return 404; they are not credentials or durable leases.

### Catalog and health

Use a dedicated credential with `retention.read` and `system` scope. Typed
`retentionGenerations`, `retentionGeneration` and `retentionHealth` decode integer JSON
directly to exact `bigint` values; do not route these reads through generic JSON helpers.

```typescript
const first = await client.retentionGenerations({ limit: 32 });
if (first.continuation !== null) {
  const second = await client.retentionGenerations({
    limit: 32, continuation: first.continuation,
  });
}
const generation = await client.retentionGeneration("7");
console.log(generation.generation.toString());
const health = await client.retentionHealth({}, { timeoutMs: 1000 });
console.log(health.catalogRevision.toString());
```

Generation input accepts `bigint`, canonical decimal strings or safe integer numbers;
unsafe numbers are rejected before network I/O. Models use camelCase. Convert individual
bigints to decimal strings when serializing for an Agent; plain `JSON.stringify` does
not support bigint. Continuations are opaque strings, ready to pass back without parsing.
Keep the state filter unchanged; an empty page with a continuation is not the final page.
There is no hidden retry or unlimited iterator. A stale cursor preserves non-retryable
`RETENTION_CATALOG_CURSOR` as `ServerError`. `CallOptions.timeoutMs` and `signal` preserve
the existing timeout/cancellation contract; server `deadlineMs` is independent. Transport
byte limits are tightened before reading and rechecked before decoding custom responses;
single-generation/health reads are capped at 2048 bytes. Malformed or ambiguous DTOs raise
`ProtocolError`. These read helpers do not authenticate cursor MACs or implement lifecycle writes.

## Fresh Retention base inspection

`scrubRetentionGeneration(generation, request={}, options={})` requires a dedicated
**system** `retention.manage` credential. Every invocation checks the physical base
again; no key, approval, tenant/path injection, retry, cached proof or repair is implied.

```ts
const controller = new AbortController();
const proof = await client.scrubRetentionGeneration(
  "1", { limits: { deadlineMs: 30000, maximumMetadataOperations: 1000000n } },
  { timeoutMs: 5000, signal: controller.signal },
);
if (!proof.fullArtifact || proof.scope !== "base_artifact") throw new Error("not a base proof");
```

Four resource limits and all result u64 fields use exact `bigint`; deadlineMs is a
bounded integer number. Inputs are closed snapshots before the first await; output is
frozen. Network timeout only tightens configured timeout, does not rewrite the business
deadline (default 30 seconds), and cancellation does not prove server work stopped.
The complete report covers immutable base only, not current overlay/whole DB health.
Success is capped at 2048 bytes, transport/error at 4096, also honoring smaller client
caps; partial/forged/over-budget proofs are rejected. Original `ServerError` diagnostics
are available explicitly, never an instruction to automatically retry.

## Retention reclamation planning and explicit terminal commands

`planRetentionReclamation`, `reclaimRetentionGenerations` and
`discardFailedRetentionGenerations` require a dedicated system `retention.manage` credential.
Planning is advisory, not a lease/health proof or automatic deletion selection.

```typescript
import { encodeRetentionReclaimRequest, decodeRetentionReclaimRequest } from "cogniviumdb";

const page = await client.planRetentionReclamation({ operation: "reclaim_retired" });
// Targets must be explicitly chosen by the application, not inferred from Eligible rows.
const savedRequest = encodeRetentionReclaimRequest({
  generations: [1n, 3n], expectedCatalogRevision: page.revision,
});
const key = "application-reclaim-001";
// Reliably persist savedRequest, key and trusted identity before sending.
const outcome = await client.reclaimRetentionGenerations(
  decodeRetentionReclaimRequest(savedRequest), { idempotencyKey: key },
);
```

Failed discard has corresponding `encodeRetentionDiscardFailedRequest` /
`decodeRetentionDiscardFailedRequest` helpers. Complete normalized CAS/grace/limits are
preserved; credentials and atomic file persistence remain the application's responsibility.
All u64 values, including generation arrays/CAS/grace, require exact `bigint`; page/output
bounds and deadlineMs are safe integer numbers. Closed own-data snapshots happen before
await; getters, symbols, custom inherited fields, array holes and extended arrays are rejected.
Results and nested arrays are actually frozen. Do not directly JSON.stringify bigint DTOs.

Plan operation is required; pass opaque continuation back unchanged with the same policy.
No automatic paging, sorting, deduplication, retry, CAS refresh or compensation occurs.
Fresh `physicalProgress` is a this-attempt observation; replay returns the original receipt
and `null` progress. Pending is not proof of completed deletion. Timeout/abort may follow
commit: explicitly confirm the original complete request/key. Concurrent commands can
return `RETENTION_WRITE_BUSY`. Options retain timeoutMs/signal without rewriting business
deadline. Plan cap is min(client cap, requested output cap), terminal min(client cap,8192),
before decoding including errors/custom transports. See the
[full guide](../../docs/RETENTION_LANGUAGE_RECLAMATION.md) and
[scoped verification](../../docs/RETENTION_LANGUAGE_RECLAMATION_VERIFICATION.md).

## Explicit Retention management

Use a separate credential with `retention.manage` and `system` scope. Registration, build
and failure marking are explicit; clients never activate, delete, poll or retry automatically.

```typescript
import { ServerError } from "cogniviumdb";

const registered = await client.registerRetentionGeneration(
  { provider: "retention.paged", optionsJson: '{"version":1}' },
  { idempotencyKey: "register-job-42" },
);
try {
  const ready = await client.buildRetentionGeneration(
    registered.generation, {}, { idempotencyKey: "build-job-42" },
  );
} catch (error) {
  if (error instanceof ServerError) {
    const progress = error.retentionBuildProgress(); // absent -> null
  }
  throw error;
}
```

`optionsJson` is an original JSON object string; its provider-specific numbers, whitespace
and duplicate fields are preserved for server validation. Build resource limits require
`bigint`, while `deadlineMs` is a finite safe integer number. `{}` selects finite defaults.
Generation and receipt counters are exact `bigint`; serialize individual counters as decimal
strings. `failRetentionGeneration(generation, { failureCode: "BUILD_ABORTED" }, options)`
is a separate administrative decision, never an automatic timeout handler.

Persist the operation key, complete request and identity before sending. A timeout or abort
can occur after commit; explicitly replay the same request and key to recover the original
receipt, whose state may differ from the current generation state. `timeoutMs` only tightens
the configured network timeout; the one-hour default server build deadline does not enlarge
it. Progress is a bounded observation, not proof of commit. Invalid progress raises
`ProtocolError` without replacing the original `ServerError`.

Activation and rollback have explicit compare-and-swap inputs. `null` is required for
first activation; missing `expectedActive` is invalid. Rollback requires a nonzero expected
active generation different from the target. Never automatically refresh CAS on conflict.

```typescript
const active = await client.activateRetentionGeneration(
  ready.generation, { expectedActive: null }, { idempotencyKey: "activate-job-42" },
);
const rolled = await client.rollbackRetentionGeneration(
  previousGeneration, { expectedActive: currentGeneration },
  { idempotencyKey: "rollback-job-43" },
);
```

`RetentionSwitchRequest.limits` accepts optional `RetentionSwitchLimits`; resource counters
are `bigint`, `deadlineMs` and `maximumTailCommits` are safe integer numbers. Omitted limits
use a 30-second server work deadline and finite budgets, not a longer network timeout or
larger server configuration. Requests are snapshotted before awaiting. Explicit replay
must retain the original target, CAS, limits and key. The original `active` receipt can be
replayed after retirement or restart; use the read helpers for current status.
