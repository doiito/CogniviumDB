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

All eleven Memory helpers also return validated typed models (sync and async):
write/delete/feedback/consolidate return `ManagedWriteResponse`; list returns a tuple of
`MemoryRecord`; search, TTL reaping, feedback reads and consolidation proof reads return
their named response models. For example:

```python
with Client(config) as client:
    result = client.search_memories({"agent_id": "agent-1"})
    for memory in result.records:
        print(memory.id, memory.version, memory.kind)
        if memory.derivation is not None:
            print(memory.derivation.consolidation_id)
```

Use attributes rather than dictionary indexing for these responses. Each model's `raw`
preserves the original wire fields; low-level `execute` still returns raw JSON. Malformed
declared fields raise `ProtocolError`. Digest fields describe server-provided proof metadata;
parsing them is not independent cryptographic verification. Other untyped endpoints remain
available through their existing methods. Request bodies remain mappings.

`max_candidates` limits returned candidates. The independent `max_index_work` keyword
(also on `AsyncClient`) defaults to 1,000,000 and accepts 1 through 100,000,000.
It is shared by sparse, fulltext, vector and graph index searches; it does not budget model
inference or authority fallback. Existing server-side stage I/O and deadline limits still apply.

## Retention administrative reads

Use a dedicated credential with `retention.read` and `system` scope. Both `Client` and
`AsyncClient` provide typed `retention_generations`, `retention_generation` and
`retention_health`. All u64 fields are exact Python integers; results are frozen models.

```python
from cogniviumdb import RetentionGenerationsRequest

with Client(config) as client:
    first = client.retention_generations(RetentionGenerationsRequest(limit=32))
    if first.continuation is not None:
        second = client.retention_generations(
            RetentionGenerationsRequest(limit=32, continuation=first.continuation)
        )
    print(client.retention_health().catalog_revision)
```

Keep the continuation string opaque and preserve the same state filter. An empty page
with a continuation is not finished. Paging and retries are explicit; set total limits
in the application if continuing beyond this example. A stale cursor raises a non-retryable
`ServerError` with code `RETENTION_CATALOG_CURSOR`; restarting a scan is an application choice.
The optional `timeout` only tightens the configured network timeout; `deadline_ms` in
the request independently bounds server work. List responses are bounded by the requested
output limit and client configuration; single-generation/health reads are additionally
bounded to 2048 bytes before parsing, including custom transports. Invalid declared DTOs
raise `ProtocolError`. These reads are not lifecycle writes or cryptographic verification.
