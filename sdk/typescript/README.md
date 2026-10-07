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
