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

`maxCandidates` limits returned candidates. The independent `maxIndexWork` option defaults
to 1,000,000 and accepts 1 through 100,000,000. It is shared by sparse, fulltext, vector and
graph index searches, excluding model inference and authority fallback. Existing server-side
stage I/O and deadline limits still apply.
