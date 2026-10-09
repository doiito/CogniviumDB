# CogniviumDB TypeScript SDK

Node.js 20+ ESM client for CogniviumDB HTTP/JSON protocol v1. The runtime has no third-party
dependencies and uses the platform `fetch` implementation with redirects and automatic retries
disabled.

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

`maxCandidates` limits returned candidates. The independent `maxIndexWork` option defaults
to 1,000,000 and accepts 1 through 100,000,000. It is shared by sparse, fulltext, vector and
graph index searches, excluding model inference and authority fallback. Existing server-side
stage I/O and deadline limits still apply.

## Retention administrative reads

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
`ProtocolError`. These helpers do not authenticate cursor MACs or implement lifecycle writes.
