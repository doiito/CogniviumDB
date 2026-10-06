# CogniviumDB Python SDK

Python 3.10+ synchronous and asynchronous clients for CogniviumDB HTTP/JSON protocol v1.

```python
from cogniviumdb import Client, ClientConfig

config = ClientConfig(
    base_url="https://db.example",
    bearer_token="read-from-a-secret-source",
)
with Client(config) as client:
    bundle = client.graph_rag(query="disk pressure", max_candidates=50)
    print(bundle.trace.sparse_candidates, bundle.trace.sparse_index_generation)
```

For local development only, set `allow_insecure_loopback=True`. Mutating methods require an
explicit idempotency key. Clients do not retry or follow redirects. Use `AsyncClient` in an async
application; never share a client across a process fork.
GraphRAG responses are validated typed models; `EvidenceBundle.raw` preserves unknown response
fields for forward compatibility.

`max_candidates` limits returned candidates. The independent `max_index_work` keyword
(also on `AsyncClient`) defaults to 1,000,000 and accepts 1 through 100,000,000.
It is shared by sparse, fulltext, vector and graph index searches; it does not budget model
inference or authority fallback. Existing server-side stage I/O and deadline limits still apply.
